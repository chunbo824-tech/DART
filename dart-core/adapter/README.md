# DART Advisor 本机适配器

独立私有 Node 组件，使用 Node 24 的 node:sqlite。执行 node --test dispatch.test.mjs。未纳入 Python wheel。

受信任的宿主负责认证传输对端、校验当前 DSH 会话、授权和工作区，提供私有绝对路径数据库。禁止由模型填写授权、日志位置、上游连接或可见性证明。所有调用端必须共用同一份持久日志，不能用新数据库绕过未决记录。instance 和 host 是稳定身份，不能随进程重启变化。仅使用新建的专用数据库，不导入旧实验日志。

1. 用 Dispatch.authorize 安装授权。instance、project、task 为作用域。handoff 全局唯一。换代必须增加 generation 并换 handoff。revoke 阻止后续发出，保留历史查询。
2. 每个经过认证的会话和连接单独构造 advisorRelay。write 须为同步提交给本机传输的函数，不能在回调中等待 RPC。已提交给传输的字节无法由撤销追回。传输和 Advisor 应由宿主控制，relay 不是任意 JSON-RPC 的安全沙箱。
3. 先记录预约，再发送。收到创建或回合响应后先持久记录，再答复上游。断线时查询 lookup。未知状态不得重发、换代、切手动渠道或按时间猜测。manual 仅预留互斥状态，未提供物理操作和解除接口。
4. 独立从同服 thread/read 读到完整回合后调用 confirm。只接受一个文本输入和一个精确签收，适用于专用签收回合。received 只代表该回合，不能用于任务验收。
5. queryWindow 需要单独认证的实时桌面可见性读取器，返回 WindowEndpoint 查询形状。缺证明时只返回 unknown。未实现桌面连接器和 Python 网关创建端，未接入日常自动调度。
