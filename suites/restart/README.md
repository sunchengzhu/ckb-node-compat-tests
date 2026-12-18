# 长链同步与接收端重启

[启动脚本](launch.py) 使用独立的白名单 Devnet。第一个参数为供块端，第二个参数为接收端。基准版和待验证版分别对应 `A` 和 `B`。接收端从高度 0 开始，只能向指定供块端请求区块。追平后，两端再交替提交交易和出块。

| 编号 | 供块端 → 接收端 | 操作 | 复核重点 |
| --- | --- | --- | --- |
| L01、L02 | 基准版 → 待验证版，反向再测 | 连续同步至高度 60,048 | 分批获取区块头及完整区块，逐块核对 |
| R01、R02 | 两个跨版本方向 | 下载进度领先验证进度时正常停机 | 使用原库与原节点身份重启，追平到 12,048 |
| R03、R04 | 两个跨版本方向 | 同一条件下强制结束接收进程 | 核对重启前后已验块、待验块和索引 |
| R05、R06 | 基准版之间，待验证版之间 | 强制结束接收进程 | 与跨版本结果对照 |

按[仓库首页](../../README.md)准备后，在根目录依次运行。脚本只向本轮创建的接收进程发送信号。若未达到下载领先的条件，不能算作完成该中断用例。

```sh
python3 -B suites/restart/launch.py A B 33214 normal 60048
python3 -B suites/restart/launch.py B A 33314 normal 60048
python3 -B suites/restart/launch.py A B 33244 clean
python3 -B suites/restart/launch.py B A 33344 clean
python3 -B suites/restart/launch.py A B 33414 kill
python3 -B suites/restart/launch.py B A 33444 kill
python3 -B suites/restart/launch.py A A 33514 kill
python3 -B suites/restart/launch.py B B 33544 kill
```

[离线复核](verify.py) 可以指定单次运行目录。无参数时要求本目录恰好包含上述 8 组记录。正常结束的 L01 和 R01 同时作为[多上游测试](../multi/)的快照来源，已有对应快照时无需重复生成。

```sh
python3 -B suites/restart/verify.py suites/restart/A-B-clean-*
python3 -B suites/restart/verify.py
```
