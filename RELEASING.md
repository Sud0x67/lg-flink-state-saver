# 发布 lg-flink-state-saver

包的首次版本为 `0.1.0`，导入名为 `lg_flink_state_saver`。
本地有构建产物不代表已经上传 PyPI；发布后需执行下面的安装验收。

## GitHub Actions Trusted Publishing（推荐）

1. 将此独立项目推送到自己的 GitHub 仓库。
2. 在 PyPI 账号的 [Publishing 页面](https://pypi.org/manage/account/publishing/)
   添加 pending publisher：项目名 `lg-flink-state-saver`、自己的 GitHub owner / repo、
   workflow 文件名 `publish.yml`、environment `pypi`。
3. 在 GitHub 仓库创建名为 `pypi` 的 environment，与上述配置一致。
4. 确认 CI 通过，更新 `pyproject.toml` 和包内 `__version__`，构建并检查。
5. 创建并推送对应 tag，例如 `v0.1.0`。`publish.yml` 会检查 tag 与版本一致，
   执行测试、构建、检查分发包，再通过 OIDC 发布到 PyPI。

首次发布需要 PyPI 账号，且项目名必须可用。
详见 [PyPI 首次 Trusted Publisher 配置](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)。

## 本机手动上传

在本机安全配置 Twine / 系统 keyring；不要把 token 写入仓库或聊天记录。

```bash
python -m build
python -m twine check dist/*
python -m twine upload dist/lg_flink_state_saver-0.1.0*
```

如果使用环境变量，Twine 用户名为 `__token__`，密码来自 `TWINE_PASSWORD`。
正式 PyPI 和 TestPyPI 的账号 / token 独立，按需先使用
`python -m twine upload --repository testpypi ...` 试发布。

发布后，在新的 Python 3.11 虚拟环境验收：

```bash
pip install --index-url https://pypi.org/simple 'lg-flink-state-saver[flink,agent]==0.1.0'
python -c 'from lg_flink_state_saver import FlinkStateSaver; print(FlinkStateSaver)'
python examples/graph_job.py
```

不要用 `--skip-existing` 掩盖部分发布失败；PyPI 上已上传的版本文件不可替换。
修改代码后应递增版本重新发布。
