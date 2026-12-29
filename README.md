# Task Forest

Task Forest 是一个可独立安装的 Codex Skill，用仓库内的任务 DAG 管理目标、依赖、提案和认领，并为 Windows 多会话开发提供共享资源准入、命令队列与回收验证。

本仓库以本机正在使用的 Codex 安装版及其注册队列为基线，从 VerseClaw 开发环境提取。开发、测试、安装和发布均在本仓库完成。

## 能力与环境

| 能力 | 要求 |
| --- | --- |
| 任务图、依赖、提案、认领租约、JSON 导出 | Python 3.10+；Windows、Linux、macOS |
| 共享内存准入、进程树限制、临时目录回收与回执 | Windows 10+；Python 3.10+；psutil |
| 排队、候选绑定、失败恢复、受管完成 | 注册工作区并使用自带队列 |
| 阶段计划、证据和验收记录 | 工作区阶段配置及任务规格 |
| Codex Hook、App Server 接续、T3 活动视图 | 按需启用宿主集成 |

阶段与模型要求来自各工作区配置。独立仓库没有继承 VerseClaw 的任务节点、开发线路限制或指定 Provider。

## 安装

~~~powershell
git clone https://github.com/Baixu22/task-forest.git
cd task-forest
python -m pip install -r skills/task-forest/requirements.txt
python -X utf8 -B tools/install.py
~~~

默认安装到 `$CODEX_HOME/skills/task-forest`；未设置 `CODEX_HOME` 时使用 `~/.codex/skills/task-forest`，与原安装位置一致。安装结果包含实际目录。使用安装依赖时的同一个 Python 执行 Skill，下一轮会话即可使用 `$task-forest`。

需要其他 Skill 发现目录时，显式指定：

~~~powershell
python -X utf8 -B tools/install.py --skills-dir "$env:USERPROFILE/.agents/skills"
~~~

也可通过 Codex 的 `$skill-installer` 安装 GitHub 仓库 `Baixu22/task-forest` 中的 `skills/task-forest`，再安装该目录的 `requirements.txt`。

已有普通安装可用以下命令升级：

~~~powershell
git pull --ff-only
python -m pip install -r skills/task-forest/requirements.txt
python -X utf8 -B tools/install.py --replace
~~~

相同内容重复安装直接返回 `unchanged`。替换前在 Skill 父目录的 `.task-forest-backups` 保存旧版，再切换目录。已服务注册队列的安装使用排空后的受管发布流程升级；安装器会指出对应队列目录。

## 创建和推进任务

将 `$skill` 设为安装器返回的目录，`$repo` 设为项目目录：

~~~powershell
$skill = "$env:USERPROFILE/.codex/skills/task-forest"
$repo = "C:/work/my-project"
python -X utf8 -B "$skill/scripts/task_forest.py" init --workspace $repo
python -X utf8 -B "$skill/scripts/task_forest.py" add-node --workspace $repo --title "完成当前功能" --status ready
python -X utf8 -B "$skill/scripts/task_forest.py" claim TF-0001 --workspace $repo --session-id my-session --worktree $repo
python -X utf8 -B "$skill/scripts/task_forest.py" show TF-0001 --workspace $repo --json
python -X utf8 -B "$skill/scripts/task_forest.py" validate --workspace $repo
~~~

`claim` 绑定会话和绝对工作树路径。后续修改、释放和提案应用使用相同身份；版本化认领还需传当前 `--claim-epoch`。通过各命令的 `--help` 查看参数。

任务数据位于项目的 `.agent-workbench/task-forest/`。通过 CLI 保存和应用提案；`export` 输出任务图和待办 JSON。

## Windows 受管执行

未注册工作区使用单命令资源管理：

~~~powershell
python -X utf8 -B "$skill/scripts/task_forest_resources.py" snapshot
python -X utf8 -B "$skill/scripts/task_forest_resources.py" run --session-id my-session --worktree $repo --memory-mib 2048 -- python -m pytest tests
python -X utf8 -B "$skill/scripts/task_forest_resources.py" runs
~~~

结束后核对同一运行的 `process_reclaimed`、`scratch_reclaimed` 和 `reclamation_verified` 均为 `true`。命令退出码与回收结果分别记录。

需要共享排队、阶段计划和受管完成时，显式注册项目：

~~~powershell
python -X utf8 -B tools/install.py --workspace $repo
~~~

注册结果返回队列 `state` 等路径。默认按仓库身份在用户目录分配状态，可用 `--state <目录>` 指定。Git worktree 共享所属仓库的路由。注册项目的重型命令通过其 `resource_queue.py --state <state> submit` 提交，完成提案通过 `submit --complete-proposal` 应用。详见 [队列与接续](skills/task-forest/references/workflow.md)。

全局资源库默认位于 `%LOCALAPPDATA%/TaskForest/resources.sqlite3`，注册表位于同目录的 `workflows.json`。新仓库测试使用隔离状态。

## 可选 Hook

~~~powershell
python -X utf8 -B tools/install.py --hooks
~~~

这会合并 SessionStart、UserPromptSubmit、Stop、Interrupt 配置并备份原 `hooks.json`。可用 `--hooks-file <文件>` 指定位置。未注册工作区返回空结果；注册项目可以读取检查点和待接续工作。

使用 App Server WebSocket 接续时，另安装可选依赖：

~~~powershell
python -m pip install -r "$skill/requirements-app-server.txt"
~~~

## 开发和验证

~~~powershell
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt
.venv/Scripts/python -X utf8 -B tools/validate.py
.venv/Scripts/python -X utf8 -B -m pytest -q
.venv/Scripts/python -X utf8 -B tools/build_release.py
~~~

Linux/macOS 使用 `.venv/bin/python`。本地 Windows 的测试和打包通过资源管理器执行；上面的测试、打包命令作为受管载荷。测试自动读取本仓库源码和隔离注册表。实际 Codex App Server 测试需显式配置 `TF1052_LIVE_CODEX_BINARY` 和要求的模型，常规测试使用本地模拟数据。

GitHub Actions 在 Windows 上运行完整回归，在 Ubuntu 上验证便携核心。主分支构建生成安装 ZIP 和 SHA-256 文件。`v*` 标签的发布工作流先测试，再创建含安装包的草稿 Release。

## 目录

~~~text
skills/task-forest/   可直接安装的完整 Skill
  scripts/           图、队列、资源、恢复和宿主适配
  references/        接口说明与通用配置示例
  agents/            Codex 展示信息
tests/               核心、工作流、恢复和分发测试
tools/               安装、验证和可重复打包
docs/                提取基线与迁移说明
.github/workflows/   CI 与草稿发布
~~~

原始输入哈希见 [提取基线](docs/extraction-baseline.json)，迁移方法见 [独立开发说明](docs/migration.md)，本地结果见 [分发验收](docs/validation.md)。采用 MIT License，保留原版权声明。
