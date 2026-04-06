"""
Crypto Algorithmic Trading Bot
==============================
Description: 
An asynchronous, high-frequency cryptocurrency trading bot built for the Bitget exchange using the CCXT library. 
It scans the top 50 gainers and losers in the market to identify trend-following opportunities. 

Key Features:
- Asynchronous Architecture: Utilizes asyncio for concurrent market scanning and non-blocking position monitoring.
- Dynamic Risk Management: Strictly limits maximum loss to 3.5% per trade using calculated dynamic position sizing based on account balance and stop-loss distance.
- Technical Indicator Analysis: Uses Pandas-TA to evaluate RSI, EMA, ATR, ADX, and Volume Moving Averages for precise entries.
- Embedded Backtesting: Runs a lightning-fast 7-day historical backtest on every potential setup to ensure positive expected value (EV) before executing a live trade.
- Automated Position Management: Features dynamic Take-Profit (TP), Stop-Loss (SL), a breakeven trailing mechanism, and EMA-based early exit triggers.
- Live Telegram Integration: Pushes real-time alerts for trade execution, position closure, and daily summaries.

Dependencies: asyncio, ccxt, pandas, pandas_ta, python-telegram-bot
"""

import asyncio
import ccxt.pro as ccxt
import pandas as pd
import pandas_ta as ta
import time, os, csv, sys
import logging
from telegram import Bot

# Setup logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.FileHandler("bot_v23_23.log", encoding='utf-8'), logging.StreamHandler()]
)

class AlgorithmicTradingBot:
    def __init__(self, api_key, secret, passphrase, tg_token, chat_id):
        # Initialize Bitget exchange instance via CCXT
        self.exchange = ccxt.bitget({
            'apiKey': api_key, 'secret': secret, 'password': passphrase,
            'enableRateLimit': True, 'options': {'defaultType': 'future'}
        })
        self.tg_bot = Bot(token=tg_token)
        self.chat_id = chat_id
        
        self.LEVERAGE = 20           
        self.current_balance = 135.0 
        
        # 🛡️ Dynamic Position Sizing (Max loss strictly locked at 3.5% per trade)
        self.RISK_PER_TRADE_PCT = 0.035  
        self.MAX_MARGIN_PCT = 0.15       

        # 🔫 High-Frequency Setup: Lowered entry thresholds for active trading
        self.MIN_EXP = 0.05          # Expected Value (EV) threshold for micro-profit testing
        self.MIN_VOL_24H = 5000000   # 24H Volume minimum set to 5M to capture mid-cap altcoins
        self.MIN_ADX = 22            # ADX threshold lowered to capture early trends
        
        # Indicator Parameters
        self.ATR_BUFFER = 2.0      
        self.MIN_ATR_PCT = 0.008    
        self.RSI_LONG_TH = 45       
        self.RSI_SHORT_TH = 55      
        self.MAX_ADX = 60            

        # Exclude stablecoins, indices, and traditional assets
        self.BLACKLIST = {'XAU', 'XAG', 'WTI', 'USDC', 'EUR', 'GBP', 'TSLA', 'AAPL', 'GOOG', 'NDX', 'DXY', 'SPX'}
        self.log_file = 'trade_log_v23_23_fast.csv'
        self.init_csv()
        
        self.MAX_POSITIONS = 4
        self.signal_alerts = {}
        self.active_symbols = set()  
        
        self.highest_roe = {}
        self.current_positions = {}     
        self.pending_close_reasons = {} 
        self.last_ema_check = {}

    def init_csv(self):
        """Initialize the CSV file for logging local trades."""
        if not os.path.exists(self.log_file):
            with open(self.log_file, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(['Time', 'Symbol', 'Rank', 'Side', 'Price', 'WR%', 'Exp', 'Notional', 'Margin', 'Status'])

    async def send_notification(self, text):
        """Send formatted HTML alerts to the configured Telegram channel."""
        try:
            await self.tg_bot.send_message(chat_id=self.chat_id, text=text, parse_mode='HTML')
        except Exception as e:
            logging.error(f"Telegram notification failed: {e}")

    def get_dynamic_config(self, pct_change):
        """Adjust Stop-Loss and Take-Profit multipliers based on recent asset volatility."""
        abs_pct = abs(pct_change)
        if abs_pct > 15: return 3.0, 4.5, "🔥 Extreme Volatility"
        elif abs_pct > 7: return 2.2, 3.5, "⚡ Active"
        return 1.8, 2.7, "🟢 Normal"

    async def get_indicators(self, symbol, limit=2016, retries=3):
        """Fetch OHLCV data and calculate technical indicators using Pandas-TA."""
        for i in range(retries):
            try:
                ohlcv = await self.exchange.fetch_ohlcv(symbol, '5m', limit=limit)
                if not ohlcv or not isinstance(ohlcv, list):
                    raise ValueError("Empty data received")
                df = pd.DataFrame(ohlcv, columns=['t', 'o', 'h', 'l', 'c', 'v']).astype(
                    {'o': 'float32', 'h': 'float32', 'l': 'float32', 'c': 'float32', 'v': 'float32'}
                )
                df['rsi'] = ta.rsi(df['c'], length=7)
                df['ema_slow'] = ta.ema(df['c'], length=50) 
                df['atr'] = ta.atr(df['h'], df['l'], df['c'], length=14)
                df['vol_ma'] = df['v'].shift(1).rolling(window=5).mean()
                
                adx_res = ta.adx(df['h'], df['l'], df['c'], length=14)
                if adx_res is not None: df['adx'] = adx_res['ADX_14']
                else: df['adx'] = 0
                return df.dropna()
            except Exception as e:
                if i < retries - 1: await asyncio.sleep(3)
                else: return None

    async def close_position(self, symbol, side, amount, reason):
        """Close an active position via market order and log the reason."""
        try:
            close_side = 'sell' if side == 'long' else 'buy'
            try:
                open_orders = await self.exchange.fetch_open_orders(symbol)
                if not open_orders and "Breakeven" not in reason: return True
            except Exception: pass

            logging.info(f"🪓 [{symbol}] Position Closed! Reason: {reason}")
            try: await self.exchange.cancel_all_orders(symbol)
            except Exception: pass
            await asyncio.sleep(0.5) 
            
            await self.exchange.create_order(symbol, 'market', close_side, float(amount))
            self.pending_close_reasons[symbol] = reason
            self.active_symbols.discard(symbol)
            return True
        except Exception as e:
            if "No order to cancel" in str(e) or "no position" in str(e).lower():
                self.active_symbols.discard(symbol)
                return True
            logging.error(f"❌ [{symbol}] Emergency close failed: {e}")
            return False

    def backtest_7d(self, df):
        """
        Run a simulated historical backtest on the last 7 days of data.
        Returns the Win Rate and Expected Value (EV) of the given strategy on this specific asset.
        """
        try:
            if df is None or len(df) < 300: return 0, 0
            full_wins, tp1_wins, losses = 0, 0, 0
            for i in range(288, len(df) - 40):
                curr, prev = df.iloc[i], df.iloc[i-1]
                p, atr_raw = curr['c'], curr['atr']
                
                safe_atr = max(atr_raw, p * self.MIN_ATR_PCT) * self.ATR_BUFFER
                is_green = curr['c'] > curr['o']
                is_red = curr['c'] < curr['o']
                prev_body = abs(prev['c'] - prev['o'])
                prev_is_huge_green = (prev['c'] > prev['o']) and (prev_body > safe_atr)
                prev_is_huge_red = (prev['c'] < prev['o']) and (prev_body > safe_atr)

                rsi_long_cond = (prev['rsi'] <= self.RSI_LONG_TH and curr['rsi'] > self.RSI_LONG_TH)
                rsi_short_cond = (prev['rsi'] >= self.RSI_SHORT_TH and curr['rsi'] < self.RSI_SHORT_TH)
                ema_long_cond = (p > curr['ema_slow'])
                ema_short_cond = (p < curr['ema_slow'])
                adx_cond = self.MIN_ADX <= curr['adx'] <= self.MAX_ADX
                
                is_long = rsi_long_cond and ema_long_cond and is_green and not prev_is_huge_red and adx_cond
                is_short = rsi_short_cond and ema_short_cond and is_red and not prev_is_huge_green and adx_cond
                vol_ok = (curr['vol_ma'] * 0.8) < curr['v'] < (curr['vol_ma'] * 4.5)
                
                if (is_long or is_short) and vol_ok:
                    entry = p
                    past_c = df['c'].iloc[i-288]
                    hist_pct = ((curr['c'] - past_c) / past_c) * 100 if past_c > 0 else 0
                    sl_m, tp_m, _ = self.get_dynamic_config(hist_pct)
                    
                    sl = entry - (safe_atr * sl_m) if is_long else entry + (safe_atr * sl_m)
                    tp1 = entry + (safe_atr * 1.5) if is_long else entry - (safe_atr * 1.5)
                    tp_final = entry + (safe_atr * tp_m) if is_long else entry - (safe_atr * tp_m)
                    
                    hit_tp1, is_be = False, False
                    for j in range(i + 1, min(i + 80, len(df))):
                        l, h = df['l'].iloc[j], df['h'].iloc[j]
                        if (is_long and l <= sl) or (is_short and h >= sl):
                            losses += 1; break
                        if not hit_tp1:
                            if (is_long and h >= tp1) or (is_short and l <= tp1): hit_tp1, is_be = True, True
                        curr_sl = entry if is_be else sl
                        if (is_long and l <= curr_sl) or (is_short and h >= curr_sl):
                            if hit_tp1: tp1_wins += 1
                            else: losses += 1
                            break
                        if (is_long and h >= tp_final) or (is_short and l <= tp_final):
                            full_wins += 1; break
                            
            total = full_wins + tp1_wins + losses
            if total < 2: return 0, 0 
            
            wr = ((full_wins + tp1_wins) / total) * 100 
            avg_full_win_R = ((1.5 + tp_m) / 2) / sl_m
            tp1_win_R = (1.5 / 2) / sl_m
            exp = ((full_wins/total) * avg_full_win_R) + ((tp1_wins/total) * tp1_win_R) - ((losses/total) * 1.0)
            return round(wr, 1), round(exp, 2)
        except Exception: return 0, 0

    async def update_balance(self):
        """Fetch the latest USDT balance from the futures wallet."""
        try:
            bal = await self.exchange.fetch_balance({'type': 'swap'})
            self.current_balance = float(bal.get('USDT', {}).get('total', 135.0))
        except Exception as e: pass

    async def position_monitor_loop(self):
        """Background thread to continuously monitor open positions."""
        logging.info("🛡️ Independent async monitoring thread started (runs every 3 seconds)")
        while True:
            try:
                await self.monitor_positions()
            except Exception as e: pass
            await asyncio.sleep(3)

    async def monitor_positions(self):
        """Checks for external triggers, manual closes, and dynamic conditions to manage open trades."""
        try:
            positions = await self.exchange.fetch_positions()
            active_pos = [p for p in positions if float(p.get('contracts', 0)) > 0]
            current_symbols = set(p['symbol'] for p in active_pos)

            # Detect closed positions and send summary alerts
            closed_symbols = self.active_symbols - current_symbols
            for sym in closed_symbols:
                last_info = self.current_positions.get(sym, {})
                pnl_pct = last_info.get('pct', 0.0)
                pnl_val = last_info.get('pnl', 0.0)
                side = last_info.get('side', 'N/A').upper()
                
                reason = self.pending_close_reasons.pop(sym, None)
                if not reason:
                    if pnl_pct > 0: reason = "🎯 Take Profit (TP) triggered"
                    else: reason = "🛑 Stop Loss (SL) triggered"
                
                clean_symbol = sym.replace(':USDT', '')
                pnl_icon = "🟢" if pnl_pct > 0 else "🩸" if pnl_pct < 0 else "🛡️"
                
                msg = (f"🏁 <b>【Position Settled】</b> - <code>{clean_symbol}</code>\n"
                       f"━━━━━━━━━━━━━━━━━━━━\n"
                       f"💼 <b>Side:</b> {side}\n"
                       f"🔴 <b>Reason:</b> {reason}\n"
                       f"{pnl_icon} <b>Final PnL:</b> <code>{pnl_pct:.2f}%</code> (approx. {pnl_val:.2f} USDT)\n"
                       f"💰 <b>Current Balance:</b> <code>{self.current_balance:.2f} USDT</code>\n"
                       f"⏰ <i>{time.strftime('%H:%M:%S')}</i>")
                await self.send_notification(msg)
                
                if sym in self.highest_roe: del self.highest_roe[sym]
                if sym in self.current_positions: del self.current_positions[sym]

            self.active_symbols = current_symbols
            current_time = time.time()

            # Iterate through open positions and apply logic
            for pos in active_pos:
                symbol = pos['symbol']
                side = pos['side'].lower()
                amount = float(pos['contracts'])
                pnl_pct = float(pos.get('percentage') or 0) 
                raw_pnl = pos.get('unrealizedPnl') or pos.get('info', {}).get('unrealizedPL', 0)
                entry_price = float(pos.get('entryPrice') or pos.get('price', 0))
                current_price = float(pos.get('markPrice') or pos.get('info', {}).get('markPrice', entry_price))
                
                self.current_positions[symbol] = {'side': side, 'pnl': float(raw_pnl), 'pct': pnl_pct}
                
                if symbol not in self.highest_roe: self.highest_roe[symbol] = pnl_pct
                else: self.highest_roe[symbol] = max(self.highest_roe[symbol], pnl_pct)
                max_roe = self.highest_roe[symbol]

                # Breakeven mechanism: Secure trades once high profitability is reached
                if max_roe >= 20.0 and entry_price > 0:
                    if side == 'long' and current_price <= (entry_price * 1.002):
                        await self.close_position(symbol, side, amount, "🛡️ Breakeven mechanism triggered")
                        continue
                    elif side == 'short' and current_price >= (entry_price * 0.998):
                        await self.close_position(symbol, side, amount, "🛡️ Breakeven mechanism triggered")
                        continue

                # EMA Exit: Close trade if price action breaches the main trend line
                if current_time - self.last_ema_check.get(symbol, 0) > 60:
                    df = await self.get_indicators(symbol, limit=100)
                    if df is not None and len(df) >= 2:
                        prev_candle = df.iloc[-2] 
                        close_price = prev_candle['c']
                        ema_slow = prev_candle['ema_slow']
                        
                        if side == 'long' and close_price < (ema_slow * 0.995):
                            await self.close_position(symbol, side, amount, "🪓 Candle body closed below EMA50")
                        elif side == 'short' and close_price > (ema_slow * 1.005):
                            await self.close_position(symbol, side, amount, "🪓 Candle body closed above EMA50")
                    
                    self.last_ema_check[symbol] = current_time

        except Exception as e: pass

    async def execute_trade(self, symbol, side, p, sl, tp1, actual_notional):
        """Creates a market order on Bitget, including Stop Loss and Take Profit attached."""
        try:
            if symbol in self.active_symbols: return False
            try: 
                await self.exchange.set_leverage(self.LEVERAGE, symbol)
                await self.exchange.set_margin_mode('isolated', symbol)
            except Exception: pass

            raw_amount = actual_notional / p
            amount = float(self.exchange.amount_to_precision(symbol, raw_amount))
            if amount <= 0: return False

            precise_sl = float(self.exchange.price_to_precision(symbol, sl))
            precise_tp1 = float(self.exchange.price_to_precision(symbol, tp1))

            order_side = 'buy' if side == 'long' else 'sell'
            params = {'stopLoss': {'triggerPrice': precise_sl}, 'takeProfit': {'triggerPrice': precise_tp1}}

            logging.info(f"🔥 Executed: {symbol} {order_side.upper()} | Notional: {actual_notional:.2f} | SL: {precise_sl}")
            order = await self.exchange.create_order(symbol, 'market', order_side, amount, params=params)
            
            self.active_symbols.add(symbol) 
            return True
        except Exception as e: return False

    async def analyze_market(self, symbol, ticker_info, rank):
        """Analyzes a specific cryptocurrency to find potential setups."""
        try:
            if len(self.active_symbols) >= self.MAX_POSITIONS: return
            if symbol in self.active_symbols: return

            pct = float(ticker_info.get('percentage', 0))
            if float(ticker_info.get('quoteVolume', 0)) < self.MIN_VOL_24H: return

            df_light = await self.get_indicators(symbol, limit=150)
            if df_light is None or len(df_light) < 20: return
            
            curr, prev = df_light.iloc[-1], df_light.iloc[-2]
            p, atr_raw, adx = curr['c'], curr['atr'], curr['adx']
            
            min_atr = p * self.MIN_ATR_PCT
            safe_atr = max(atr_raw, min_atr) * self.ATR_BUFFER
            
            is_green = curr['c'] > curr['o']
            is_red = curr['c'] < curr['o']
            prev_body = abs(prev['c'] - prev['o'])
            prev_is_huge_green = (prev['c'] > prev['o']) and (prev_body > safe_atr)
            prev_is_huge_red = (prev['c'] < prev['o']) and (prev_body > safe_atr)

            rsi_long_cond = (prev['rsi'] <= self.RSI_LONG_TH and curr['rsi'] > self.RSI_LONG_TH)
            rsi_short_cond = (prev['rsi'] >= self.RSI_SHORT_TH and curr['rsi'] < self.RSI_SHORT_TH)
            ema_long_cond = (p > curr['ema_slow'])
            ema_short_cond = (p < curr['ema_slow'])
            adx_cond = self.MIN_ADX <= adx <= self.MAX_ADX

            # Determine entry conditions
            is_long = rsi_long_cond and ema_long_cond and is_green and not prev_is_huge_red and adx_cond
            is_short = rsi_short_cond and ema_short_cond and is_red and not prev_is_huge_green and adx_cond
            vol_ok = (curr['vol_ma'] * 0.8) < curr['v'] < (curr['vol_ma'] * 4.5)
            
            if not ((is_long or is_short) and vol_ok): return

            side_str = "long" if is_long else "short"
            direction = "🟢 LONG" if is_long else "🔴 SHORT"
            alert_key = f"{symbol}_{direction}"
            
            # Rate limiting repetitive alerts
            if time.time() - self.signal_alerts.get(alert_key, 0) < 3600: return

            df_full = await self.get_indicators(symbol, limit=2016)
            if df_full is None: return
            
            wr, exp = self.backtest_7d(df_full)

            if exp < self.MIN_EXP: 
                self.signal_alerts[alert_key] = time.time() - 3300 
                return

            sl_m, tp_m, status = self.get_dynamic_config(pct)
            
            # Dynamic SL and TP Calculation based on ATR
            sl = p - (safe_atr * sl_m) if is_long else p + (safe_atr * sl_m)
            tp1 = p + (safe_atr * 1.5) if is_long else p - (safe_atr * 1.5)
            
            # Position Sizing Logic (Risk management locked)
            sl_dist_pct = abs(p - sl) / p
            max_risk_usd = self.current_balance * self.RISK_PER_TRADE_PCT 
            
            ideal_notional = max_risk_usd / sl_dist_pct
            max_notional_allowed = (self.current_balance * self.MAX_MARGIN_PCT) * self.LEVERAGE 
            actual_notional = min(ideal_notional, max_notional_allowed)
            actual_margin = actual_notional / self.LEVERAGE
            
            trade_success = await self.execute_trade(symbol, side_str, p, sl, tp1, actual_notional)
            
            if trade_success:
                clean_symbol = symbol.replace(':USDT', '')
                msg = (f"🎯 <b>【High-Frequency Trade Executed】</b> - <code>{clean_symbol}</code>\n"
                       f"━━━━━━━━━━━━━━━━━━━━\n"
                       f"📊 <b>Direction:</b> {direction} | <b>Win Rate:</b> <code>{wr}%</code>\n"
                       f"💼 <b>Margin Used:</b> <code>{actual_margin:.2f} USDT</code> (Max Risk: 3.5%)\n"
                       f"🛡️ <b>Stop Loss (SL):</b> <code>{sl:.6f}</code>\n"
                       f"🎯 <b>Take Profit (TP1):</b> <code>{tp1:.6f}</code>\n"
                       f"⏰ <i>{time.strftime('%H:%M:%S')}</i>")
                await self.send_notification(msg)
                self.signal_alerts[alert_key] = time.time()
                
        except Exception as e: logging.error(f"[{symbol}] Analysis error: {e}")

    async def safe_job(self, t, r, sem):
        """Concurrency controller for analyzing markets."""
        async with sem: await self.analyze_market(t['symbol'], t, r)

    async def start(self):
        """Main lifecycle of the bot. Starts the monitoring loop and initiates market scanning."""
        await self.exchange.load_markets()
        print(f"🚀 High-Frequency Bot Started | ADX:22 | 5M Vol | Dynamic Risk Mgmt")
        
        start_msg = (f"🚀 <b>High-Frequency Trading Bot Online!</b>\n"
                     f"[System Update]: Entry thresholds optimized (ADX: 22 / 5M Liquidity) to double radar coverage. "
                     f"Protected by a strict 3.5% dynamic position sizing system. Commencing automated market scanning!")
        await self.send_notification(start_msg)
        
        # Dispatch background monitor thread
        asyncio.create_task(self.position_monitor_loop())
        
        while True:
            try:
                start_time = time.time()
                await self.update_balance()
                
                # Fetching the highest volatility pairs (Top 50 gainers & Top 50 losers)
                tickers = await self.exchange.fetch_tickers()
                valid = [t for s, t in tickers.items() if s.endswith(':USDT') and s.split('/')[0] not in self.BLACKLIST]
                sorted_valid = sorted(valid, key=lambda x: float(x.get('percentage', 0)), reverse=True)
                targets = sorted_valid[:50] + sorted_valid[-50:]
                
                # Concurrency Semaphore to prevent rate limiting
                sem = asyncio.Semaphore(5) 
                await asyncio.gather(*[self.safe_job(targets[i], i, sem) for i in range(len(targets))])
                
                elapsed = time.time() - start_time
                wait_time = max(1, int(45 - elapsed))
                for i in range(wait_time, 0, -1):
                    sys.stdout.write(f"\r⏳ Main loop latency {int(elapsed)}s | Positions: {len(self.active_symbols)}/{self.MAX_POSITIONS} | Balance: ${self.current_balance:.1f} | Next scan in: {i}s...    ")
                    sys.stdout.flush()
                    await asyncio.sleep(1)
            except Exception as e: await asyncio.sleep(10)

if __name__ == "__main__":
    # Ensure keys are stored via environment variables for security in production
    API_KEY = ''
    API_SECRET = ''
    API_PASS = ''
    TG_TOKEN = ''
    CHAT_ID = ''

    scanner = AlgorithmicTradingBot(API_KEY, API_SECRET, API_PASS, TG_TOKEN, CHAT_ID)
    asyncio.run(scanner.start())
