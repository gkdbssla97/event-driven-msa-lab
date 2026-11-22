#!/usr/bin/env python3
"""MCP 서버 사전 점검: --mcp-config 와 같은 JSON으로 서버를 띄워 initialize → tools/list 를 확인한다.

    mcp-check.py '<mcp-config JSON>' <서버 이름> [도구 이름 '<인자 JSON>' ...]

claude -p 는 MCP 서버가 기동에 실패해도 그대로 진행하고, 모델은 도구 없이 이름을 추측하며 턴만 쓴다.
diagnose.sh --mcp 가 claude 를 부르기 전에 이 점검을 돌린다. 도구 이름과 인자를 주면 그 도구를 호출해 결과를 출력한다.
"""
import json
import os
import subprocess
import sys


def main():
    if len(sys.argv) < 3 or len(sys.argv) % 2 == 0:
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        sys.exit(64)
    server = json.loads(sys.argv[1])["mcpServers"][sys.argv[2]]
    calls = list(zip(sys.argv[3::2], sys.argv[4::2]))
    env = dict(os.environ, **server.get("env", {}))
    proc = subprocess.Popen([server["command"], *server.get("args", [])], env=env, text=True,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)

    def request(msg_id, method, params=None):
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": msg_id, "method": method, "params": params or {}}) + "\n")
        proc.stdin.flush()
        line = proc.stdout.readline()
        if not line:
            sys.exit(f"error: MCP 서버가 응답 없이 종료됐습니다(exit {proc.wait()}). 서버 로그를 확인하세요.")
        return json.loads(line)

    try:
        init = request(1, "initialize", {"protocolVersion": "2024-11-05", "capabilities": {},
                                         "clientInfo": {"name": "mcp-check", "version": "0"}})
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        tools = request(2, "tools/list")["result"]["tools"]
        info = init["result"]["serverInfo"]
        print(f"{info['name']} {info['version']}: 도구 {len(tools)}개 ({', '.join(t['name'] for t in tools)})")
        if not tools:
            sys.exit("error: 등록된 도구가 없습니다.")
        for i, (name, args) in enumerate(calls):
            result = request(10 + i, "tools/call", {"name": name, "arguments": json.loads(args)})["result"]
            print(f"\n### {name} {args}\n" + "\n".join(c.get("text", "") for c in result["content"]))
    finally:
        proc.stdin.close()
        proc.wait(timeout=15)


if __name__ == "__main__":
    main()
