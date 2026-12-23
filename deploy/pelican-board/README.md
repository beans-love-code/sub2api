# Sub2API 模型巡检看板

这是站点「降智检测」内嵌页面的静态前端，由入口 Nginx 在 /pelican-test/ 提供。它使用同源 /pelican-test/api/public 读取公开结果，并使用现有的管理员接口管理分组。管理员在页面上每次添加一个分组，选择绑定该分组的本人站内 API Key 和目录中可用的模型，再决定是否开启每 30 分钟一次的自动巡检。普通访问者只看结果。

两个项目为鹈鹕骑车 SVG 和瓷砖测试。瓷砖题要求回答 15×15 单位方格铺砖问题，标准答案为 20；题目要求不得运行代码或搜索，也不必证明最优。缓存率按缓存读取 Token ÷ 输入 Token 计算；上游未返回缓存用量时显示“—”。SVG 只作人工参考；请求异常会与答题未通过分别标注。当前模型从所选 Key 的目录移除时，重新选择模型并保存。更换模型或 Key 后，新目标从空记录开始，以免把不同模型的结果混在一起。

静态页面发布使用 `publish.py`：先把 board.js、board.css 以带内容散列的新文件名放到现有静态根目录，再原子替换 index.html。旧资源保留，回退时原子恢复旧入口页，不需要重载 Nginx。

题目、判分和巡检周期由入口节点的 `/opt/sub2api-pelican/board.py` 负责，不在静态页面里实现。把本目录文件复制到入口节点的 `/tmp/pelican-board-stage-tiles-30m/` 后，以 root 启动 `systemd-run --unit=pelican-tiles-30m-upgrade --collect /bin/bash /tmp/pelican-board-stage-tiles-30m/apply-when-idle.sh`。执行器每 10 秒检查一次；确认所有巡检空闲且下次任务至少 20 秒后，再备份服务文件、更新题目和 30 分钟周期、重启服务并发布静态页面。回退文件为 `/opt/sub2api-pelican/board.py.before-tiles-30min`；静态页面可用 `publish.py rollback` 原子恢复。
