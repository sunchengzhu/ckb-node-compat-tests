# 最低费率和 Alert 通知

两个本机 Devnet 节点互连。第二个节点只将第一个节点加入白名单并主动连接。

| 用例 | 如何构造 | 检查内容 |
| --- | --- | --- |
| [最低费率不同](other.py#L8) | 供块方和接收方的最低费率分别设为 1,000 和 10,000 shannons/KB。仅向供块方提交低费交易，再由供块方出块 | 接收方拒绝低费交易入池后仍能接受包含该交易的有效区块。另发一笔高费交易检查普通转发 |
| [Alert 能力](other.py#L85) | 从两端的 Devnet 配置识别 Alert 支持情况。若有支持方，用临时签名配置发送本地测试通知 | 分别记录配置声明、协议协商、发送接口和通知接收情况。没有声明支持的节点时跳过发送 |
| [重连后通信](other.py#L85) | 在 Alert 用例中断开并重连 3 次，再从主动连接的一端提交普通交易 | 对端入池并出块，两端确认该交易，核对链头、索引及封禁列表 |

## 运行

按仓库首页准备 Devnet 文件。使用 Python 3.11+，从仓库根目录依次运行。仅 Alert 用例需要 coincurve。

```sh
python3 suites/policy/other.py fee A B 38810
python3 suites/policy/other.py fee B A 38820
python3 -m pip install coincurve==21.0.0
python3 suites/policy/other.py alert A B 38910
python3 suites/policy/other.py alert B A 38920
```

参数顺序为用例、第一个节点程序、第二个节点程序、起始端口。两个程序参数可以相同，便于同版对照。节点使用起始端口及偏移 1、4、5。每次在本目录生成 `run-*` 子目录。查看 `results.jsonl` 中的 `fee` 或 `alert` 和 `reconnect` 记录。

Alert 是能力观察项。通知的接收观察窗口为 5 秒。`delivered` 为 `null` 表示没有实际发出通知。`done` 表示两端完成区块和普通交易检查，判断通知能否传递需要查看 `alert` 行。
