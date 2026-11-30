#!/usr/bin/env python3
"""Generates the `evm t8n` fixtures that `tests/t8n.rs` replays.

Every case is one block around an ETC fork activation. `evm t8n` executes it with the ETC
ruleset named in `fork` and credits the flat `--state.reward` passed here, which is the ECIP-1017
winner reward of that block (uncles are only used in era 0, where the `(8 - delta) / 8` and
`1/32` formulas coincide with ECIP-1017). The fixture keeps the inputs, the signed transaction
RLP and the post state and result, so the Rust test can compare the state root, the per-account
post state and the receipts of `EtcEvmConfig` with them.

`evm` is built from a checkout of the reference ETC client (this script needs one, and Go) with
`etc_networks.go` added through a Go build overlay (the checkout is not modified): it
registers `ClassicChainConfig` and `MordorChainConfig` as the rulesets `ETC_Classic` and
`ETC_Mordor`, whose rules follow `currentNumber`. The other rulesets and the t8n tool are the
checkout's, unchanged.

Usage: `python3 -I generate.py path/to/reference-client` from this directory.
"""

import json
import os
import subprocess
import sys
import tempfile

REFERENCE = sys.argv[1] if len(sys.argv) > 1 else sys.exit(__doc__)
OUT_DIR = os.path.dirname(os.path.abspath(__file__))
EVM = None

ETC = 10**18
# Well-known ethereum/tests account.
SENDER = "0xa94f5374fce5edbc8e2a8697c15331677e6ebf0b"
SENDER_KEY = "0x45a915e4d060149eb4365960e6a7a45f334393093061116b197e3240065ff2d8"
COINBASE = "0x2adc25665018aa1fe0e6bc666dac8fc2697ff9ba"
GAS_PRICE = hex(10 * 10**9)

C1 = "0x000000000000000000000000000000000000c001"
C2 = "0x000000000000000000000000000000000000c002"
C3 = "0x000000000000000000000000000000000000c003"
EMPTY = "0x000000000000000000000000000000000000e000"
RECIPIENT = "0x0000000000000000000000000000000000001000"
UNCLE_A = "0x000000000000000000000000000000000000a001"
UNCLE_B = "0x000000000000000000000000000000000000a002"


def addr20(address):
    return address[2:]


def word(value):
    return "0x" + value.to_bytes(32, "big").hex()


def account(balance=0, code="0x", nonce=0, storage=None):
    out = {"balance": hex(balance), "code": code, "nonce": hex(nonce), "storage": {}}
    if storage:
        out["storage"] = {word(k): word(v) for k, v in storage.items()}
    return out


def sender(balance=100 * ETC):
    return {SENDER: account(balance)}


def tx(nonce, to, gas=100000, value=0, data="0x", chain_id=None, access_list=None):
    out = {
        "type": "0x1" if access_list is not None else "0x0",
        "nonce": hex(nonce),
        "gasPrice": GAS_PRICE,
        "gas": hex(gas),
        "to": to,
        "value": hex(value),
        "input": data,
        "v": "0x0",
        "r": "0x0",
        "s": "0x0",
        "secretKey": SENDER_KEY,
    }
    if chain_id is not None:
        out["chainId"] = hex(chain_id)
    else:
        # Pre-EIP-155 forks: t8n must sign with the Frontier signer.
        out["protected"] = False
    if access_list is not None:
        out["accessList"] = access_list
    return out


def env(number, ommers=None):
    out = {
        "currentCoinbase": COINBASE,
        "currentDifficulty": "0x20000",
        "currentGasLimit": "0x1000000",
        "currentNumber": hex(number),
        "currentTimestamp": hex(1000),
    }
    if ommers:
        out["ommers"] = [{"delta": delta, "address": address} for delta, address in ommers]
    return out


# Zero-value CALL/DELEGATECALL argument pushes: retLen, retOff, argsLen, argsOff (and value).
CALL_ARGS = "6000" * 5 + "73"
DELEGATECALL_ARGS = "6000" * 4 + "73"

# Die Hard window (3,000,000..8,771,999): EIP-155 and EIP-160 without EIP-161 and EIP-170, a
# combination no Ethereum ruleset has. These cases run under `ETC_Classic`, the mainnet config
# (`params.ClassicChainConfig`), so the block number selects the rules. E0..E3
# are empty: a CALL target that does not exist, one that exists empty, a zero-value transfer
# target and a SELFDESTRUCT beneficiary; all four stay in the state before Atlantis.
E0 = "0x000000000000000000000000000000000000e000"
E1 = "0x000000000000000000000000000000000000e001"
E2 = "0x000000000000000000000000000000000000e002"
E3 = "0x000000000000000000000000000000000000e003"
# PUSH2 0xffff PUSH1 3 EXP PUSH1 0 SSTORE: a two-byte exponent, 50 gas per byte from EIP-160.
EXP_TO_SLOT0 = "61ffff60030a600055"


def window_case(number, reward, chain_id):
    """Zero-value CALLs to E0 and E1 then EXP, a zero-value transfer to E2, a SELFDESTRUCT to E3,
    an unprotected transfer and a 24,577-byte deploy; protected when `chain_id` is set."""
    calls = "".join(CALL_ARGS + addr20(target) + "5af150" for target in (E0, E1))
    return dict(
        fork="ETC_Classic", chain="classic", chain_id=61, reward=reward,
        env=env(number),
        pre={
            **sender(),
            E1: account(),
            C1: account(code="0x" + calls + EXP_TO_SLOT0 + "00", nonce=1),
            C2: account(code="0x73" + addr20(E3) + "ff", nonce=1),
        },
        txs=[
            tx(0, C1, chain_id=chain_id),
            tx(1, E2, gas=21000, chain_id=chain_id),
            tx(2, C2, chain_id=chain_id),
            tx(3, RECIPIENT, gas=21000, value=ETC),
            # PUSH3 24577 PUSH1 0 RETURN: 24,577 zero bytes, one over the EIP-170 limit.
            tx(4, None, gas=5_200_000, data="0x620060016000f3", chain_id=chain_id),
        ],
    )


DIE_HARD_WINDOW = {
    # Last Tangerine block: EXP at 10 gas per byte; a protected transaction would be rejected.
    "tangerine_last": window_case(2_999_999, 5 * ETC, None),
    "die_hard": window_case(3_000_000, 5 * ETC, 61),
    "die_hard_last": window_case(8_771_999, 4 * ETC, 61),
    # Same body under Atlantis: E0..E3 are cleared and the oversized deploy fails.
    "atlantis_first": window_case(8_772_000, 4 * ETC, 61),
}

CASES = {
    # Era 0, Frontier rules; two uncles check the `(8 - delta) / 8` and `1/32` formulas.
    "frontier_uncles": dict(
        fork="Frontier", chain="classic", chain_id=61, reward=5 * ETC,
        env=env(10, ommers=[(1, UNCLE_A), (2, UNCLE_B)]),
        pre=sender(),
        txs=[
            tx(0, RECIPIENT, gas=21000, value=ETC),
            # PUSH1 1 PUSH1 0 SSTORE STOP: a creation that deploys empty code.
            tx(1, None, data="0x6001600055" + "00"),
        ],
    ),
    # Homestead: DELEGATECALL keeps the caller's storage and ADDRESS. The call gets an explicit
    # 30,000 gas (PUSH2 0x7530): forwarding all remaining gas is out of gas before EIP-150.
    "homestead": dict(
        fork="Homestead", chain="classic", chain_id=61, reward=5 * ETC,
        env=env(1_150_000),
        pre={
            **sender(),
            C1: account(code="0x" + DELEGATECALL_ARGS + addr20(C2) + "617530f45000", nonce=1),
            C2: account(code="0x3060005500", nonce=1),
        },
        txs=[tx(0, C1)],
    ),
    # ECIP-1015 / EIP-150 repricing: SLOAD, BALANCE, EXTCODESIZE and the 63/64 CALL rule.
    "tangerine": dict(
        fork="EIP150", chain="classic", chain_id=61, reward=5 * ETC,
        env=env(2_500_000),
        pre={
            **sender(),
            C1: account(
                code="0x" + "60005450" + "303150" + "303b50" + CALL_ARGS + addr20(C2) + "5af15000",
                nonce=1,
            ),
            C2: account(code="0x6007600155" + "00", nonce=1),
        },
        txs=[tx(0, C1)],
    ),
    **DIE_HARD_WINDOW,
    # Last block of era 0 and first block of era 1 (ECIP-1017).
    "gotham_era0": dict(
        fork="EIP158", chain="classic", chain_id=61, reward=5 * ETC,
        env=env(5_000_000),
        pre=sender(),
        txs=[tx(0, RECIPIENT, gas=21000, value=ETC, chain_id=61)],
    ),
    "gotham_era1": dict(
        fork="EIP158", chain="classic", chain_id=61, reward=4 * ETC,
        env=env(5_000_001),
        pre=sender(),
        txs=[tx(0, RECIPIENT, gas=21000, value=ETC, chain_id=61)],
    ),
    # Atlantis: EIP-161 clears a touched empty account, REVERT, status receipts.
    "atlantis": dict(
        fork="ETC_Atlantis", chain="classic", chain_id=61, reward=4 * ETC,
        env=env(8_772_000),
        pre={
            **sender(),
            EMPTY: account(),
            C1: account(code="0x" + CALL_ARGS + addr20(EMPTY) + "5af150" + "600160005500", nonce=1),
            C3: account(code="0x60006000fd", nonce=1),
        },
        txs=[tx(0, C1, chain_id=61), tx(1, C3, chain_id=61)],
    ),
    # Agharta: SHL, CREATE2, EXTCODEHASH and Petersburg SSTORE pricing.
    "agharta": dict(
        fork="ETC_Agharta", chain="classic", chain_id=61, reward=4 * ETC,
        env=env(9_573_000),
        pre={
            **sender(),
            C1: account(
                code="0x" + "600160021b600055" + "60006000600060f5600155".replace("60f5", "6000f5")
                + "303f60025500",
                nonce=1,
            ),
        },
        txs=[tx(0, C1, gas=200000, chain_id=61)],
    ),
    # Phoenix: CHAINID is 61, SELFBALANCE, EIP-2200 SSTORE.
    "phoenix": dict(
        fork="ETC_Phoenix", chain="classic", chain_id=61, reward=3_200_000_000_000_000_000,
        env=env(10_500_839),
        pre={**sender(), C1: account(balance=10, code="0x4660005547600155" + "00", nonce=1)},
        txs=[tx(0, C1, value=5, chain_id=61)],
    ),
    # Magneto: EIP-2930 access list transaction and EIP-2929 warm/cold SLOAD costs.
    "magneto": dict(
        fork="ETC_Magneto", chain="classic", chain_id=61, reward=3_200_000_000_000_000_000,
        env=env(13_189_133),
        pre={
            **sender(),
            C1: account(
                code="0x" + "60005450" + "60015450" + "60025450" + "6001600355" + "00",
                nonce=1,
                storage={0: 1, 1: 1},
            ),
        },
        txs=[
            tx(
                0, C1, chain_id=61,
                access_list=[{"address": C1, "storageKeys": ["0x" + "00" * 32, "0x" + "00" * 31 + "01"]}],
            )
        ],
    ),
    "magneto_mordor": dict(
        fork="ETC_Magneto", chain="mordor", chain_id=63, reward=4 * ETC,
        env=env(3_985_893),
        pre={**sender(), C1: account(code="0x4660005500", nonce=1)},
        txs=[tx(0, C1, chain_id=63)],
    ),
    # Mystique: EIP-3541 rejects code starting with 0xEF, EIP-3529 refunds.
    "mystique": dict(
        fork="ETC_Mystique", chain="classic", chain_id=61, reward=3_200_000_000_000_000_000,
        env=env(14_525_000),
        pre={
            **sender(),
            C1: account(
                code="0x" + "6000600055" + "6000600155" + "6000600255" + "00",
                nonce=1,
                storage={0: 1, 1: 1, 2: 1},
            ),
        },
        txs=[
            # PUSH1 0xEF PUSH1 0 MSTORE8 PUSH1 1 PUSH1 0 RETURN.
            tx(0, None, data="0x60ef60005360016000f3", chain_id=61),
            tx(1, C1, chain_id=61),
        ],
    ),
    "mystique_mordor": dict(
        fork="ETC_Mystique", chain="mordor", chain_id=63, reward=3_200_000_000_000_000_000,
        env=env(5_520_000),
        pre=sender(),
        txs=[tx(0, None, data="0x60ef60005360016000f3", chain_id=63)],
    ),
    # Spiral: BASEFEE is invalid, PUSH0 and the warm COINBASE are valid, EIP-3860 limits
    # initcode.
    "spiral": dict(
        fork="ETC_Spiral", chain="classic", chain_id=61, reward=2_560_000_000_000_000_000,
        env=env(19_250_000),
        pre={
            **sender(),
            C1: account(code="0x4860005500", nonce=1),
            C2: account(code="0x5f5f5560015f55413160015500", nonce=1),
            # PUSH3 49153 PUSH1 0 PUSH1 0 CREATE PUSH1 2 SSTORE STOP.
            C3: account(code="0x6200c00160006000f060025500", nonce=1),
        },
        txs=[
            tx(0, C1, gas=200000, chain_id=61),
            tx(1, C2, gas=200000, chain_id=61),
            tx(2, C3, gas=200000, chain_id=61),
        ],
    ),
    "spiral_mordor": dict(
        fork="ETC_Spiral", chain="mordor", chain_id=63, reward=2_048_000_000_000_000_000,
        env=env(9_957_000),
        pre={**sender(), C1: account(code="0x4860005500", nonce=1), C2: account(code="0x4660005500", nonce=1)},
        txs=[tx(0, C1, chain_id=63), tx(1, C2, chain_id=63)],
    ),
}


def run(name, case):
    with tempfile.TemporaryDirectory() as tmp:
        paths = {}
        for key in ("env", "pre", "txs"):
            paths[key] = os.path.join(tmp, f"{key}.json")
            with open(paths[key], "w") as f:
                json.dump(case[key], f)
        body = os.path.join(tmp, "body.rlp")
        out = subprocess.run(
            [
                EVM, "t8n",
                f"--state.fork={case['fork']}",
                f"--state.chainid={case['chain_id']}",
                f"--state.reward={case['reward']}",
                f"--input.alloc={paths['pre']}",
                f"--input.env={paths['env']}",
                f"--input.txs={paths['txs']}",
                "--output.alloc=stdout",
                "--output.result=stdout",
                "--output.body=body.rlp",
                f"--output.basedir={tmp}",
            ],
            capture_output=True, text=True,
        )
        if out.returncode != 0:
            raise SystemExit(f"{name}: evm t8n failed:\n{out.stderr}")
        result = json.loads(out.stdout)
        with open(body) as f:
            body_rlp = json.load(f)
    if any(r.get("error") for r in result["result"].get("rejected", []) or []):
        raise SystemExit(f"{name}: rejected transactions: {result['result']['rejected']}")
    fixture = {
        "fork": case["fork"],
        "chain": case["chain"],
        "chainId": case["chain_id"],
        "reward": hex(case["reward"]),
        "env": case["env"],
        "pre": case["pre"],
        "body": body_rlp,
        "post": result["alloc"],
        "result": result["result"],
    }
    with open(os.path.join(OUT_DIR, f"{name}.json"), "w") as f:
        json.dump(fixture, f, indent=1)
        f.write("\n")
    receipts = ",".join(r["status"] for r in result["result"]["receipts"])
    print(f"{name}: root {result['result']['stateRoot']} gas {result['result']['gasUsed']} status [{receipts}]")


def build_evm(tmp):
    """Builds `evm` from the reference client checkout with the ETC network rulesets into `tmp`."""
    source = os.path.join(OUT_DIR, "etc_networks.go")
    target = os.path.join(os.path.abspath(REFERENCE), "tests", "zz_retc_etc_networks.go")
    overlay = os.path.join(tmp, "overlay.json")
    with open(overlay, "w") as f:
        json.dump({"Replace": {target: source}}, f)
    evm = os.path.join(tmp, "evm")
    subprocess.run(
        ["go", "build", f"-overlay={overlay}", "-o", evm, "./cmd/evm"],
        cwd=REFERENCE, env={**os.environ, "GOFLAGS": "-mod=readonly", "GOWORK": "off"},
        check=True,
    )
    return evm


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as build_dir:
        EVM = build_evm(build_dir)
        for name, case in CASES.items():
            run(name, case)
