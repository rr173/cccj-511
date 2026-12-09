# borg-trash —— 本地 Borg 仓库的可撤销删除

`borg-trash` 在不改动 Borg 本身的前提下，为本地 repokey 仓库增加「暂存删除
（软删除）」能力。被暂存的档案离开普通档案列表、原名立刻可用于新备份，但数据
原封不动地保留在仓库里，并由一张持久凭证（token）托管；值班人员之后可以凭凭证
提取、找回（恢复到空闲名称）或确认清除（真正释放空间）。

## 适用范围与前提

- 本地 Borg 仓库（repokey / repokey-blake2 等），已安装 Borg 1.2.x，且 `borg`
  在 PATH 中。
- 仓库口令仍按 Borg 的常规方式提供（`BORG_PASSPHRASE`、keyring 等），本工具不
  接触密钥。
- 单仓库、多进程并发安全；不支持远程仓库（ssh: 路径）。

## 安装

把 `borg-trash` 放到 PATH 中的可执行目录即可，例如：

    install -m 0755 borg-trash ~/.local/bin/borg-trash

它是一个无第三方依赖的纯 Python 3 脚本（仅标准库），通过调用本机 `borg` 工作。

## 命令一览

所有命令都用 `--repo` 指定仓库路径：

    borg-trash --repo /srv/backup/repo <子命令> ...

| 子命令 | 作用 |
| --- | --- |
| `stage ARCHIVE` | 暂存（软删除）一个活动档案；成功时在标准输出打印凭证 |
| `extract TOKEN` | 按凭证把原档案提取到当前目录（透传给 `borg extract`） |
| `restore TOKEN NEWNAME` | 把暂存档案找回到一个空闲名称，凭证随即失效 |
| `purge TOKEN [--compact]` | 确认清除，凭证失效；加 `--compact` 立即压实回收空间 |
| `list [--json]` | 列出普通档案与全部凭证（自动隐藏暂存名） |
| `compact [--threshold N]` | 先重放修复日志，再运行 `borg compact` |
| `usage [--json]` | 报告实际占用的磁盘字节（同一存储对象的多个硬链接只计一次） |

## 典型值班流程

### 1. 暂存一个档案（拿到凭证，原名立即释放）

    $ borg-trash --repo /srv/backup/repo stage web-2026-12-01
    9f2c...e1
    archive 'web-2026-12-01' staged for revocable deletion.
    credential token (save it): 9f2c...e1

- 第一行即持久凭证，请妥善保存（它也是之后唯一的提取/找回凭据）。
- 该档案立即从 `borg-trash list` 的普通列表消失，`borg create ...::web-2026-12-01`
  可以马上用原名做新备份。
- 原 Borg 的 `borg delete repo::archive` 普通删除仍然照常可用，互不影响。

### 2. 复核期间按凭证提取原文件

    mkdir /tmp/review && cd /tmp/review
    borg-trash --repo /srv/backup/repo extract 9f2c...e1

也可以把额外参数透传给 `borg extract`（用 `--` 分隔），例如只提取某个路径：

    borg-trash --repo /srv/backup/repo extract 9f2c...e1 -- srv/www/htdocs

普通活动档案仍可按名提取：`borg-trash --repo REPO extract --name web-latest`。

### 3. 找回：恢复到一个空闲名称

    borg-trash --repo /srv/backup/repo restore 9f2c...e1 web-2026-12-01-recovered

- 成功后该档案以新名称出现在普通列表，可通过普通入口提取，**凭证同时失效**。
- 若目标名称已被占用，命令明确报冲突并以非零状态退出；活动档案和凭证都保持
  原样，不会发生任何移动。

### 4. 确认清除并真正释放空间

    borg-trash --repo /srv/backup/repo purge 9f2c...e1
    borg-trash --repo /srv/backup/repo compact --threshold 0
    # 或一步完成：
    borg-trash --repo /srv/backup/repo purge 9f2c...e1 --compact

- `purge` 使凭证失效并删除暂存档案；只有随后 `compact` 才会把空闲区块归还给
  文件系统（Borg 的空间回收本来就发生在压实阶段）。
- 未知或已失效的凭证无法读出或改变任何档案，只会得到明确报错。

### 查看状态与占用

    borg-trash --repo /srv/backup/repo list
    borg-trash --repo /srv/backup/repo usage

## 工作原理（与可靠性保证对应）

1. **隐藏命名空间**：暂存把档案重命名为保留前缀 `.borgtrash-<token>-<原名>`。
   Borg 档案名不允许 `/`，故采用点前缀；所有本工具入口都会过滤该前缀，普通
   列表里看不到暂存档案。凭证里记录暂存后的真实档案 ID（`borg rename` 会生成
   新 ID），凭证唯一标识当时撤下的那一份档案实例。
2. **仓库外的只追加凭证日志**：状态保存在仓库**之外**的状态目录
   `同级/.borg-trash-state-<仓库名>/journal.log`（可用环境变量
   `BORG_TRASH_STATE_DIR` 统一改到别处，目录下按仓库绝对路径再分子目录）。
   这一点很关键：Borg 的 rename/delete/check 事务会重写仓库目录，日志若放在
   仓库内部会被事务回滚或丢弃。放在仓库外后，任何 Borg 事务（包括压实崩溃）
   都无法触碰凭证状态。旧版本若曾把状态写在仓库内的 `borg-trash/` 目录，首次
   以排他方式打开时会自动迁移到外部目录。每行 JSON 带 CRC32，逐条 `fsync`
   文件与目录；每次变更写「intent」再写「committed/aborted」。进程被杀死、
   尾部只写了一半时，重开会自动重放：rename/delete 已生效就补提交，未生效就
   回滚——档案可见性、凭证有效性、可提取内容始终回到变更前或变更后的确定状态，
   不会停在中间态。损坏的尾部行会被跳过并从下一行重新同步，此前已确认的凭证
   状态不受影响。
3. **两层锁**：
   - 凭证日志上的 `flock`：变更取排他锁，提取取共享锁并一直持有到 `borg
     extract` 子进程结束。因此提取进行期间，任何 `purge/restore/stage` 都必须
     等待；多个提取彼此可并发。
   - Borg 自身的仓库锁：备份、压实、删除按 Borg 原有序列化，提取在开始时按
     档案 ID 钉住快照，持读锁完成整次读取。
4. **提取快照隔离**：提取事务开始时解析并校验凭证对应的档案 ID，然后由 Borg
     钉住该档案。即使提取因输出停顿而暂停，期间凭证被（在锁外排队的）清除使用、
     或旧名被新备份占用，恢复后本次提取仍输出开始时那份档案的完整原文件。凭证
     失效之后才发起的新提取会明确报错。
5. **压实崩溃**：压实只重写数据段、不触碰凭证日志；若压实写入的尾部受损，Borg
     重开时回滚压实事务，而压实之前已确认的凭证变更仍然有效。之后可继续处理
     凭证、创建备份和压实。

## 空间回收的计量口径

`usage` 与测试都按实际磁盘块（`st_blocks`，等价于 `du`）统计，并按 `(设备号,
inode)` 去重——同一存储对象的多个目录入口（硬链接）只计一次。

代表性场景（两份暂存档案：共享 16 MiB，各自独占 64 MiB 与 32 MiB，内容基本不
可压缩，两凭证均有效且已压实）：仅清除含 64 MiB 独占文件的凭证并压实后，实际
分配总量减少约 64 MiB（≥ 题目要求的 48 MiB）；共享的 16 MiB 因另一张凭证仍在
引用而保留，另一张凭证仍可完整提取并找回，字节与暂存前一致。

## 测试

- `tests/acceptance.sh`：端到端验收（暂存/列表/改名复用/提取/找回冲突/清除/
  日志损坏/并发快照/48 MiB 空间回收）。
- `tests/crash-tests.sh`：崩溃恢复（暂存与清除的两个重放分支、压实中途被杀、
  杀后继续备份/凭证操作/压实并通过 `borg check`）。

两个脚本都在独立临时目录中创建一次性仓库，不触碰仓库之外的数据。
