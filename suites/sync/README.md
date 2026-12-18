# 节点互连和从创世块同步

基准版对应命令参数 `A`，待验证版对应 `B`。运行前按[仓库首页](../../README.md)准备本地程序。

| 编号 | 场景 | 检查 |
| --- | --- | --- |
| P01、P02 | 两端分别主动连接对方 | 对照连接方向与协商后的 Sync、RelayV3 版本，轮流出块，核对双方链头与封禁列表 |
| S01、S02 | 普通连接，轮换供块版本 | 从创世块同步到 2,048，交换交易并继续跟块 |
| S03、S04 | 白名单连接，轮换供块版本 | 接收端只允许指定节点，逐块匹配供块端发送、接收端处理及完整区块 |

[协议用例](proto.py) 的第一个参数是主动连接方，最后一个是监听方。

```sh
python3 -B suites/sync/proto.py A 31020 ordinary B
python3 -B suites/sync/proto.py B 31040 ordinary A
```

[冷启动用例](cold.py) 的第一个参数是**供块方**。由另一版本的接收端发起连接。触发重连或冷启动时，区块传输方向和拨号方向可能相反。

```sh
python3 -B suites/sync/cold.py A 31100 ordinary
python3 -B suites/sync/cold.py B 31120 ordinary
python3 -B suites/sync/cold.py A 31140 whitelist
python3 -B suites/sync/cold.py B 31160 whitelist
```

检查运行目录中的 `results.jsonl` 和 `blocks.jsonl`。长链用例见[长链和重启](../restart/)，供块方也处于初始同步时见[唯一对端](../ibd/)。
