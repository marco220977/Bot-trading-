#!/usr/bin/env python3
# SOLANA MEME SNIPER BOT v4 - CODE ANNOTE
# Chaque ligne expliquee en francais

import asyncio
import json
import os
import sys
import time
import base64
import logging
import argparse
import ssl

from datetime import datetime
from typing import Optional, Set

import aiohttp
import websockets

from websockets.server import WebSocketServerProtocol
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction
from solana.rpc.async_api import AsyncClient
from solana.rpc.types import TxOpts
from solana.rpc.commitment import Confirmed


class WsLogHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.clients: Set = set()

    def emit(self, record):
        msg = self.format(record)
        loop = asyncio.get_event_loop()
        if loop.is_running():
            loop.call_soon_threadsafe(
                lambda: asyncio.ensure_future(self._bcast(msg, record.levelname))
            )

    async def _bcast(self, msg, level):
        dead = set()
        for ws in self.clients:
            try:
                await ws.send(json.dumps({
                    "type": "log",
                    "msg": msg,
                    "level": level,
                    "ts": now()
                }))
            except:
                dead.add(ws)
        self.clients -= dead


ws_log_handler = WsLogHandler()
ws_log_handler.setFormatter(logging.Formatter("%(message)s"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("bot_v4.log", encoding="utf-8"),
        ws_log_handler,
    ]
)
log = logging.getLogger("sniper_v4")

def now():
    return datetime.now().strftime("%H:%M:%S")


CONFIG_PATH = "config.json"

DEFAULT_CONFIG = {
    "private_key":              "",
    "buy_amount_sol":           0.01,
    "max_concurrent_trades":    1,
    "profit_target_pct":        8.0,
    "profit_target2_pct":       15.0,
    "stop_loss_pct":            10.0,
    "trailing_stop_pct":        2.0,
    "max_hold_seconds":         120,
    "min_liquidity_sol":        20.0,
    "min_token_age_sec":        20,
    "max_token_age_sec":        300,
    "slippage_bps":             1000,
    "daily_loss_limit_sol":     0.1,
    "daily_profit_target_sol":  0.3,
    "auto_sweep":               False,
    "profit_wallet":            "",
    "keep_capital_sol":         1.0,
    "rpc_url":  "https://api.mainnet-beta.solana.com",
    "priority_fee_lamports":    200000,
    "dashboard_port":           8765,
    "dashboard_host":           "0.0.0.0"
}

def load_config():
    if not os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "w") as f:
            json.dump(DEFAULT_CONFIG, f, indent=2)
        log.warning("config.json cree - remplis private_key et relance")
        sys.exit(0)

    with open(CONFIG_PATH) as f:
        cfg = json.load(f)

    for k, v in DEFAULT_CONFIG.items():
        cfg.setdefault(k, v)

    return cfg

def save_config(cfg):
    with open(CONFIG_PATH, "w") as f:
        json.dump(cfg, f, indent=2)

def load_wallet(pk: str) -> Keypair:
    pk = pk.strip()
    try:
        return Keypair.from_base58_string(pk)
    except:
        pass
    try:
        if pk.startswith("["):
            return Keypair.from_bytes(bytes(json.loads(pk)))
    except:
        pass
    try:
        b = bytes.fromhex(pk)
        return Keypair.from_bytes(b) if len(b) == 64 else Keypair.from_seed(b)
    except:
        pass
    log.error("Cle privee invalide - copie toute la cle depuis Phantom")
    sys.exit(1)


class State:
    def __init__(self):
        self.running = False
        self.dry_run = False
        self.detected = 0
        self.trades = 0
        self.wins = 0
        self.losses = 0
        self.pnl = 0.0
        self.in_play = 0.0
        self.session_start = None
        self.paused_reason = ""
        self.open_trades: dict = {}
        self.history: list = []
        self.cfg: dict = {}

state = State()
clients: Set = set()


async def bcast(payload: dict):
    dead = set()
    for ws in clients:
        try:
            await ws.send(json.dumps(payload))
        except:
            dead.add(ws)
    clients.difference_update(dead)
    ws_log_handler.clients.difference_update(dead)

async def bcast_stats():
    mins = round((time.time() - state.session_start) / 60, 1) if state.session_start else 0
    await bcast({
        "type":          "stats",
        "running":       state.running,
        "dry_run":       state.dry_run,
        "detected":      state.detected,
        "trades":        state.trades,
        "wins":          state.wins,
        "losses":        state.losses,
        "pnl":           round(state.pnl, 5),
        "sol_in_play":   round(state.in_play, 4),
        "session_mins":  mins,
        "paused_reason": state.paused_reason,
        "open_trades":   list(state.open_trades.values()),
        "history":       state.history[-25:]
    })


async def check_limits(cfg) -> bool:
    if state.pnl <= -cfg["daily_loss_limit_sol"]:
        state.paused_reason = f"STOP perte -{cfg['daily_loss_limit_sol']} SOL"
        log.warning(state.paused_reason)
        await bcast({"type": "alert", "level": "danger", "msg": state.paused_reason})
        return False
    if state.pnl >= cfg["daily_profit_target_sol"]:
        state.paused_reason = f"OBJECTIF +{cfg['daily_profit_target_sol']} SOL atteint!"
        log.info(state.paused_reason)
        await bcast({"type": "alert", "level": "success", "msg": state.paused_reason})
        return False
    return True


WSOL   = "So11111111111111111111111111111111111111112"
JQUOTE = "https://quote-api.jup.ag/v6/quote"
JSWAP  = "https://quote-api.jup.ag/v6/swap"

def make_ssl_context():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx

def make_session():
    ssl_ctx = make_ssl_context()
    connector = aiohttp.TCPConnector(ssl=ssl_ctx, limit=20)
    timeout = aiohttp.ClientTimeout(total=15, connect=5)
    return aiohttp.ClientSession(connector=connector, timeout=timeout)

async def get_quote(session, in_mint, out_mint, amount, slippage) -> Optional[dict]:
    for attempt in range(3):
        try:
            async with session.get(
                JQUOTE,
                params={
                    "inputMint":   in_mint,
                    "outputMint":  out_mint,
                    "amount":      amount,
                    "slippageBps": slippage
                },
                timeout=aiohttp.ClientTimeout(total=10)
            ) as r:
                if r.status == 200:
                    return await r.json()
                log.warning(f"Quote HTTP {r.status} (essai {attempt+1}/3)")
        except aiohttp.ClientConnectorSSLError:
            log.warning(f"SSL erreur Jupiter (essai {attempt+1}/3)")
            await asyncio.sleep(1)
        except Exception as e:
            log.warning(f"Quote erreur: {e} (essai {attempt+1}/3)")
            await asyncio.sleep(1)
    return None

async def execute_swap(session, client, wallet, quote, fee) -> Optional[str]:
    try:
        async with session.post(
            JSWAP,
            json={
                "quoteResponse":             quote,
                "userPublicKey":             str(wallet.pubkey()),
                "wrapAndUnwrapSol":          True,
                "prioritizationFeeLamports": fee,
                "dynamicComputeUnitLimit":   True
            },
            timeout=aiohttp.ClientTimeout(total=15)
        ) as r:
            if r.status != 200:
                return None
            data = await r.json()
            tx = VersionedTransaction.from_bytes(base64.b64decode(data["swapTransaction"]))
            signed = wallet.sign_message(bytes(tx.message))
            tx_signed = VersionedTransaction(tx.message, [signed])
            res = await client.send_raw_transaction(
                bytes(tx_signed),
                opts=TxOpts(skip_preflight=False, preflight_commitment=Confirmed)
            )
            return str(res.value)
    except Exception as e:
        log.warning(f"Swap erreur: {e}")
        return None


async def sweep(client, wallet, cfg):
    dest = cfg.get("profit_wallet", "").strip()
    keep = float(cfg.get("keep_capital_sol", 1.0))
    if not dest:
        return
    try:
        from solders.pubkey import Pubkey
        from solders.system_program import transfer, TransferParams
        from solders.message import Message
        from solders.transaction import Transaction as LTx
        dest_pk = Pubkey.from_string(dest)
        bal = (await client.get_balance(wallet.pubkey())).value / 1e9
        excess = bal - keep - 0.002
        if excess <= 0.001:
            return
        lam = int(excess * 1e9)
        ix = transfer(TransferParams(from_pubkey=wallet.pubkey(), to_pubkey=dest_pk, lamports=lam))
        bh = (await client.get_latest_blockhash()).value.blockhash
        tx = LTx([wallet], Message([ix], wallet.pubkey()), bh)
        res = await client.send_raw_transaction(bytes(tx), opts=TxOpts(skip_preflight=False, preflight_commitment=Confirmed))
        log.info(f"  Sweep {excess:.4f} SOL vers {dest[:12]}...")
        await bcast({"type":"sweep","amount":round(excess,5),"dest":dest,"tx":str(res.value),"ts":now()})
    except Exception as e:
        log.warning(f"  Sweep erreur: {e}")


async def check_token_safe(session, mint: str, cfg: dict) -> tuple:
    min_liq = cfg.get("min_liquidity_sol", 20.0)
    min_age = cfg.get("min_token_age_sec", 20)
    max_age = cfg.get("max_token_age_sec", 300)
    try:
        async with session.get(
            f"https://api.dexscreener.com/latest/dex/tokens/{mint}",
            timeout=aiohttp.ClientTimeout(total=6)
        ) as r:
            if r.status != 200:
                return True, "DexScreener indispo"
            data  = await r.json()
            pairs = data.get("pairs") or []
            if not pairs:
                return True, "nouveau (pas indexe)"
            pair = next((p for p in pairs if p.get("chainId") == "solana"), None)
            if not pair:
                return False, "aucune paire Solana"
            liq_usd = float(pair.get("liquidity", {}).get("usd", 0))
            liq_sol = liq_usd / 150
            if liq_sol < min_liq:
                return False, f"liq {liq_sol:.1f} SOL < {min_liq}"
            created = pair.get("pairCreatedAt", 0)
            age = 9999
            if created:
                age = (time.time() * 1000 - created) / 1000
                if age < min_age:
                    return False, f"trop recent {age:.0f}s"
                if age > max_age:
                    return False, f"trop vieux {age:.0f}s"
            vol5 = float(pair.get("volume", {}).get("m5", 0))
            if liq_usd > 0 and vol5 > liq_usd * 4:
                return False, "volume suspect"
            chg5 = float(pair.get("priceChange", {}).get("m5", 0))
            if chg5 < -40:
                return False, f"chute {chg5:.0f}% en 5min"
            return True, f"OK liq:{liq_sol:.1f}SOL age:{age:.0f}s"
    except Exception as e:
        return True, f"verif ignoree ({e})"


async def monitor_and_sell(session, client, wallet, cfg, mint, symbol,
                            tokens_received, sol_spent_lam, semaphore):
    target1   = cfg["profit_target_pct"]
    target2   = cfg.get("profit_target2_pct", 15.0)
    stop_loss = cfg["stop_loss_pct"]
    trailing  = cfg.get("trailing_stop_pct", 2.0) / 100
    max_hold  = cfg.get("max_hold_seconds", 120)
    start     = time.time()
    peak = sol_spent_lam
    sold_half   = False
    tokens_left = tokens_received
    total_recv  = 0
    sell_reason = "timeout"
    log.info(f"  [{symbol}] T1:+{target1}% T2:+{target2}% Stop:-{stop_loss}%")
    while True:
        await asyncio.sleep(2)
        elapsed = time.time() - start
        if elapsed > max_hold:
            sell_reason = "timeout"
            break
        q = await get_quote(session, mint, WSOL, tokens_left, cfg["slippage_bps"])
        if not q:
            continue
        sol_out = int(q["outAmount"])
        pnl_pct = (sol_out - sol_spent_lam) / sol_spent_lam * 100
        if mint in state.open_trades:
            state.open_trades[mint]["pnl_pct"] = round(pnl_pct, 2)
            await bcast_stats()
        log.info(f"  [{symbol}] PnL:{pnl_pct:+.2f}% ({elapsed:.0f}s)")
        if sol_out > peak:
            peak = sol_out
        if not sold_half and pnl_pct >= target1:
            half = tokens_left // 2
            qh = await get_quote(session, mint, WSOL, half, cfg["slippage_bps"])
            if qh:
                tx1 = await execute_swap(session, client, wallet, qh, cfg["priority_fee_lamports"])
                if tx1:
                    recv1 = int(qh["outAmount"]) / 1e9
                    total_recv  += recv1
                    tokens_left -= half
                    sold_half    = True
                    log.info(f"  [{symbol}] 50% vendus a +{pnl_pct:.1f}% -> {recv1:.4f} SOL | TX:{tx1}")
        if sold_half:
            drawdown = (peak - sol_out) / peak
            if drawdown >= trailing or pnl_pct >= target2:
                sell_reason = "trailing T2"
                break
        if pnl_pct <= -stop_loss:
            sell_reason = "stop loss"
            break
    if tokens_left > 0:
        qf = await get_quote(session, mint, WSOL, tokens_left, cfg["slippage_bps"])
        if qf:
            txf = await execute_swap(session, client, wallet, qf, cfg["priority_fee_lamports"])
            if txf:
                rf = int(qf["outAmount"]) / 1e9
                total_recv += rf
                log.info(f"  [{symbol}] Reste vendu {rf:.4f} SOL | TX:{txf}")
    sol_spent = sol_spent_lam / 1e9
    pnl = total_recv - sol_spent
    win = pnl >= 0
    state.pnl     += pnl
    state.in_play -= sol_spent
    if win: state.wins   += 1
    else:   state.losses += 1
    log.info(f"  [{symbol}] {'GAIN' if win else 'PERTE'} {sell_reason} PnL:{pnl:+.4f} SOL")
    rec = {
        "symbol":    symbol,
        "mint":      mint,
        "pnl":       round(pnl, 5),
        "pnl_pct":   round(pnl / sol_spent * 100, 2) if sol_spent else 0,
        "sol_spent": round(sol_spent, 4),
        "reason":    sell_reason,
        "win":       win,
        "ts":        now()
    }
    state.history.append(rec)
    await bcast({"type": "trade", "trade": rec})
    if not await check_limits(cfg):
        state.running = False
    state.open_trades.pop(mint, None)
    if cfg.get("auto_sweep") and cfg.get("profit_wallet") and not cfg.get("dry_run"):
        await sweep(client, wallet, cfg)
    await bcast_stats()
    semaphore.release()


async def buy_token(session, client, wallet, cfg, mint, symbol, semaphore, active):
    await semaphore.acquire()
    active.add(mint)
    log.info(f"Analyse [{symbol}] {mint[:12]}...")
    buy_lam = int(cfg["buy_amount_sol"] * 1e9)
    safe, reason = await check_token_safe(session, mint, cfg)
    if not safe:
        log.warning(f"  [{symbol}] Ignore: {reason}")
        active.discard(mint)
        semaphore.release()
        return
    log.info(f"  [{symbol}] OK: {reason}")
    if cfg.get("dry_run"):
        log.info(f"  [{symbol}] [SIM] Achat fictif {cfg['buy_amount_sol']} SOL")
        state.open_trades[mint] = {"symbol": symbol, "mint": mint, "buy_sol": cfg["buy_amount_sol"], "pnl_pct": 0.0, "ts": now()}
        state.trades  += 1
        state.in_play += cfg["buy_amount_sol"]
        await bcast_stats()
        await asyncio.sleep(15)
        import random
        pnl_pct = random.uniform(-8, 10)
        pnl = cfg["buy_amount_sol"] * pnl_pct / 100
        state.open_trades.pop(mint, None)
        state.pnl     += pnl
        state.in_play -= cfg["buy_amount_sol"]
        if pnl >= 0: state.wins   += 1
        else:        state.losses += 1
        log.info(f"  [{symbol}] [SIM] PnL:{pnl:+.4f} SOL ({pnl_pct:+.1f}%)")
        rec = {"symbol": symbol, "pnl": round(pnl, 5), "pnl_pct": round(pnl_pct, 2), "sol_spent": cfg["buy_amount_sol"], "reason": "sim", "win": pnl >= 0, "ts": now()}
        state.history.append(rec)
        await check_limits(cfg)
        await bcast_stats()
        active.discard(mint)
        semaphore.release()
        return
    quote = await get_quote(session, WSOL, mint, buy_lam, cfg["slippage_bps"])
    if not quote:
        log.error(f"  [{symbol}] Quote impossible - Jupiter inaccessible")
        active.discard(mint)
        semaphore.release()
        return
    tokens_out = int(quote["outAmount"])
    tx = await execute_swap(session, client, wallet, quote, cfg["priority_fee_lamports"])
    if not tx:
        log.error(f"  [{symbol}] Achat echoue")
        active.discard(mint)
        semaphore.release()
        return
    log.info(f"  [{symbol}] Achete {tokens_out:,} tokens | TX:{tx}")
    state.open_trades[mint] = {"symbol": symbol, "mint": mint, "buy_sol": cfg["buy_amount_sol"], "pnl_pct": 0.0, "ts": now()}
    state.trades  += 1
    state.in_play += cfg["buy_amount_sol"]
    await bcast_stats()
    asyncio.create_task(monitor_and_sell(session, client, wallet, cfg, mint, symbol, tokens_out, buy_lam, semaphore))


PUMPWS    = "wss://pumpportal.fun/api/data"
pump_task = None

async def pump_listener(cfg, wallet):
    semaphore = asyncio.Semaphore(cfg["max_concurrent_trades"])
    active: set = set()
    session = make_session()
    async with session:
        client = AsyncClient(cfg["rpc_url"])
        try:
            while state.running:
                try:
                    async with websockets.connect(PUMPWS, ping_interval=20, ping_timeout=10) as ws:
                        await ws.send(json.dumps({"method": "subscribeNewToken"}))
                        log.info("Connecte Pump.fun - en attente tokens...")
                        await bcast_stats()
                        async for raw in ws:
                            if not state.running:
                                break
                            try:
                                msg = json.loads(raw)
                            except:
                                continue
                            mint   = msg.get("mint", "")
                            symbol = msg.get("symbol", "???")
                            if not mint or mint in active:
                                continue
                            state.detected += 1
                            log.info(f"NOUVEAU  | {mint[:14]}...")
                            await bcast_stats()
                            if not await check_limits(cfg):
                                state.running = False
                                break
                            if len(state.open_trades) >= cfg["max_concurrent_trades"]:
                                continue
                            run_cfg = dict(cfg)
                            run_cfg["dry_run"] = state.dry_run
                            asyncio.create_task(buy_token(session, client, wallet, run_cfg, mint, symbol, semaphore, active))
                except websockets.ConnectionClosedError:
                    if state.running:
                        log.warning("WS deconnecte -> reconn 5s...")
                        await asyncio.sleep(5)
                except Exception as e:
                    log.error(f"WS erreur: {e} -> reconn 10s...")
                    await asyncio.sleep(10)
        finally:
            await client.close()
    await bcast_stats()


async def dashboard_handler(ws: WebSocketServerProtocol):
    clients.add(ws)
    ws_log_handler.clients.add(ws)
    cfg = load_config()
    state.cfg = cfg
    log.info(f"Dashboard connecte: {ws.remote_address}")
    await bcast_stats()
    await ws.send(json.dumps({"type": "config", "config": {k: v for k, v in cfg.items() if k != "private_key"}}))
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except:
                continue
            cmd = msg.get("cmd")
            if cmd == "start" and not state.running:
                for k in ["buy_amount_sol", "profit_target_pct", "profit_target2_pct",
                          "stop_loss_pct", "trailing_stop_pct", "slippage_bps",
                          "min_liquidity_sol", "max_concurrent_trades",
                          "daily_loss_limit_sol", "daily_profit_target_sol",
                          "auto_sweep", "profit_wallet", "keep_capital_sol"]:
                    if k in msg.get("params", {}):
                        cfg[k] = msg["params"][k]
                state.cfg          = cfg
                state.running      = True
                state.dry_run      = msg.get("dry_run", False)
                state.session_start = time.time()
                state.paused_reason = ""
                log.info(f"Bot {'SIM' if state.dry_run else 'REEL'} demarre")
                wallet = load_wallet(cfg["private_key"])
                global pump_task
                pump_task = asyncio.create_task(pump_listener(cfg, wallet))
                await bcast_stats()
            elif cmd == "stop" and state.running:
                state.running = False
                if pump_task:
                    pump_task.cancel()
                log.info("Bot arrete")
                await bcast_stats()
            elif cmd == "update_config":
                for k, v in msg.get("params", {}).items():
                    if k != "private_key":
                        cfg[k] = v
                state.cfg = cfg
                save_config(cfg)
                log.info("Config sauvegardee")
            elif cmd == "ping":
                await ws.send(json.dumps({"type": "pong"}))
    except websockets.ConnectionClosedError:
        pass
    finally:
        clients.discard(ws)
        ws_log_handler.clients.discard(ws)


async def main(args):
    cfg = load_config()
    if not cfg["private_key"]:
        log.error("private_key vide dans config.json")
        sys.exit(1)
    state.cfg     = cfg
    state.dry_run = args.dry_run
    host = cfg["dashboard_host"]
    port = cfg["dashboard_port"]
    log.info("=" * 55)
    log.info("SOLANA MEME SNIPER BOT v4")
    log.info(f"   Dashboard : ws://{host}:{port}")
    log.info(f"   Capital   : {cfg['buy_amount_sol']} SOL x {cfg['max_concurrent_trades']} max")
    log.info(f"   T1:+{cfg['profit_target_pct']}%(50%) T2:+{cfg.get('profit_target2_pct',15)}%(50%) Stop:-{cfg['stop_loss_pct']}%")
    if args.dry_run:
        log.info("   MODE SIMULATION")
    log.info("=" * 55)
    async with websockets.serve(dashboard_handler, host, port):
        log.info(f"WebSocket pret sur {host}:{port}")
        await asyncio.Future()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Lance en mode simulation (aucun vrai trade)")
    args = parser.parse_args()
    try:
        asyncio.run(main(args))
    except KeyboardInterrupt:
        log.info("Arrete par Ctrl+C")
