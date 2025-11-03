import argparse
import time
import json
import sys
from datetime import datetime, timezone
import requests
from requests.auth import HTTPBasicAuth

def iso_now():
    return datetime.now(timezone.utc).isoformat()

def write_status(base_url, thing_id, user, password, value=0, timeout=5.0):
    """
    Escreve diretamente o valor da propriedade:
    PUT /api/2/things/{thingId}/features/status/properties/value  body: 0
    """
    # URL-encode manual do ':' no thingId (seguro p/ qualquer client)
    safe_thing_id = thing_id.replace(":", "%3A")
    url = f"{base_url.rstrip('/')}/api/2/things/{safe_thing_id}/features/status/properties/value"

    headers = {"Content-Type": "application/json"}
    data = json.dumps(value)
    t_send = iso_now()
    try:
        resp = requests.put(
            url,
            headers=headers,
            data=data,
            auth=HTTPBasicAuth(user, password),
            timeout=timeout,
        )
        ok = 200 <= resp.status_code < 300
        return {
            "sent_timestamp": t_send,
            "status_code": resp.status_code,
            "ok": ok,
            "error": None if ok else resp.text[:500],
        }
    except Exception as e:
        return {
            "sent_timestamp": t_send,
            "status_code": None,
            "ok": False,
            "error": str(e),
        }

def run_sequence(base_url, thing_id, user, password, interval_s, repeats):
    print(f"== Disparos Ditto -> Device | interval={interval_s}s | repeats={repeats}")
    for i in range(repeats):
        res = write_status(base_url, thing_id, user, password, value=0)
        line = (f"[{i+1:03d}] sent={res['sent_timestamp']} "
                f"http={res['status_code']} ok={res['ok']} "
                f"{'err='+res['error'] if not res['ok'] and res['error'] else ''}")
        print(line, flush=True)
        if i < repeats - 1:
            time.sleep(interval_s)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Atualiza features/status/value=0 no Eclipse Ditto em intervalos fixos."
    )
    parser.add_argument("--base-url", default="http://localhost:8080",
                        help="Base URL do Ditto (ex: http://localhost:8080)")
    parser.add_argument("--thing-id", default="org.example:smartac",
                        help="Thing ID (ex: org.example:smartac)")
    parser.add_argument("--user", default="ditto", help="Usuário Basic Auth")
    parser.add_argument("--password", default="ditto", help="Senha Basic Auth")
    parser.add_argument("--interval", type=float, default=5.0,
                        help="Intervalo em segundos entre disparos (ex: 5, 2.5, 0.5)")
    parser.add_argument("--repeats", type=int, default=20,
                        help="Quantidade de disparos")

    # presets convenientes: --preset 5s | 2p5s | 0p5s
    parser.add_argument("--preset", choices=["5s", "2p5s", "0p5s"], default=None,
                        help="Atalho para intervalos comuns")

    args = parser.parse_args()

    if args.preset:
        if args.preset == "5s":
            args.interval = 5.0
        elif args.preset == "2p5s":
            args.interval = 2.5
        elif args.preset == "0p5s":
            args.interval = 0.5

    try:
        run_sequence(args.base_url, args.thing_id, args.user, args.password,
                     args.interval, args.repeats)
    except KeyboardInterrupt:
        print("\nInterrompido pelo usuário.", file=sys.stderr)
