"""Read-only comparison of two authorized local CKB nodes. No output files."""

import argparse
from http.client import HTTPConnection, HTTPException
import json
import re
import sys


class CheckFailed(Exception):
    """Only fixed, non-sensitive descriptions and public heights go here."""


def check(condition, message):
    if not condition:
        raise CheckFailed(message)


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # Never echo user-supplied strings (for example an accidentally pasted URL).
        self.exit(2, "参数无效。请查看 --help，仅提供端口号和十进制高度。\n")


class LocalNode:
    def __init__(self, role, port):
        self.role = role
        self.port = port

    def rpc(self, method, *params):
        # Direct loopback HTTP; no proxy, redirects, URL arguments or credentials.
        conn = HTTPConnection("127.0.0.1", self.port, timeout=15)
        request = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        error = f"{self.role}的 {method} 请求失败，请检查本地 RPC 和模块配置"
        try:
            conn.request("POST", "/", json.dumps(request), {"Content-Type": "application/json"})
            response = conn.getresponse()
            check(response.status == 200, error)
            result = json.loads(response.read())
        except (OSError, HTTPException, ValueError, RecursionError):
            raise CheckFailed(error) from None
        finally:
            conn.close()
        check(isinstance(result, dict) and result.get("id") == 1
              and result.get("jsonrpc") == "2.0" and not result.get("error")
              and "result" in result, error)
        return result["result"]

    def block_hash(self, height):
        value = self.rpc("get_block_hash", hex(height))
        check(isinstance(value, str) and re.fullmatch(r"0x[0-9a-fA-F]{64}", value),
              f"{self.role}无法读取高度 {height} 的主链哈希")
        return value.lower()

    def raw_block(self, height):
        value = self.rpc("get_block_by_number", hex(height), "0x0")
        if isinstance(value, dict):
            value = value.get("block")
        check(isinstance(value, str) and re.fullmatch(r"0x[0-9a-fA-F]+", value)
              and len(value) % 2 == 0, f"{self.role}无法读取高度 {height} 的完整区块")
        return bytes.fromhex(value[2:])

    def tip(self):
        header = self.rpc("get_tip_header")
        index = self.rpc("get_indexer_tip")
        check(isinstance(header, dict) and isinstance(index, dict),
              f"{self.role}缺少链头或索引信息")
        number = header.get("number")
        check(isinstance(number, str) and re.fullmatch(r"0x[0-9a-fA-F]+", number),
              f"{self.role}链头高度无效")
        height = int(number, 16)
        digest = self.block_hash(height)
        check(header.get("hash") == digest, f"{self.role}采样期间链头归属变化")
        check(index.get("block_number") == number and index.get("block_hash") == digest,
              f"{self.role}链头与索引未对齐，或采样期间有新块")
        return height, digest

    def identity(self):
        info = self.rpc("local_node_info")
        key = info.get("node_id") if isinstance(info, dict) else None
        check(isinstance(key, str) and key, f"{self.role}缺少节点身份字段")
        return key

    def peers(self):
        entries = self.rpc("get_peers")
        check(isinstance(entries, list) and all(isinstance(p, dict) and
              isinstance(p.get("node_id"), str) and p["node_id"] for p in entries),
              f"{self.role}对端信息无效")
        return [p["node_id"] for p in entries]


def check_pair(source, receiver, source_id, receiver_id):
    check(receiver.peers() == [source_id], "接收端未单独连接指定供块端")
    check(receiver_id in source.peers(), "供块端未观察到接收端")


def compare(source, receiver, start, end, single_source):
    source_id, receiver_id = source.identity(), receiver.identity()
    check(source_id != receiver_id, "两个端口对应相同的节点身份")
    check(source.block_hash(0) == receiver.block_hash(0), "两端创世块不同")
    anchor = source.block_hash(end)
    check(anchor == receiver.block_hash(end), "区间终点的主链哈希不同")

    for height in range(start, end + 1):
        if single_source:
            check_pair(source, receiver, source_id, receiver_id)
        check(source.block_hash(height) == receiver.block_hash(height),
              f"高度 {height} 的主链哈希不同")
        check(source.raw_block(height) == receiver.raw_block(height),
              f"高度 {height} 的完整区块内容不同")

    tip = source.tip()
    check(tip == receiver.tip(), "两端链头高度或哈希不同，或采样期间有新块")
    check(tip[0] >= end and source.block_hash(end) == receiver.block_hash(end) == anchor,
          "采样结束时区间终点发生变化")
    check((source.identity(), receiver.identity()) == (source_id, receiver_id),
          "采样期间节点身份变化")
    if single_source:
        check_pair(source, receiver, source_id, receiver_id)
    print(f"区间 {start}–{end} 的 {end - start + 1} 个完整区块及主链哈希一致。")
    print(f"双方链头与索引的高度、哈希一致，采样高度 {tip[0]}。")
    if single_source:
        print(f"{end - start + 2} 次对端核对中，接收端均只连接指定供块端。")


def main():
    parser = Parser(description="只读核对两个已授权的本机 CKB 节点。")
    parser.add_argument("--source-port", type=int, required=True, help="供块端本机 RPC 端口")
    parser.add_argument("--receiver-port", type=int, required=True, help="接收端本机 RPC 端口")
    parser.add_argument("--start", type=int, required=True, help="起始高度（含）")
    parser.add_argument("--end", type=int, required=True, help="结束高度（含）")
    parser.add_argument("--single-source", action="store_true", help="逐块及结束时检查唯一对端")
    args = parser.parse_args()
    if not (1 <= args.source_port <= 65535 and 1 <= args.receiver_port <= 65535
            and args.source_port != args.receiver_port and 0 <= args.start <= args.end):
        parser.error("invalid port or range")
    try:
        compare(LocalNode("供块端", args.source_port), LocalNode("接收端", args.receiver_port),
                args.start, args.end, args.single_source)
    except CheckFailed as exc:
        print(f"未通过核对。{exc}。", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
