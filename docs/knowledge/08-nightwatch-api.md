# 夜航社 API 离线检索

适用模块为 collector、relay、core。快照日期为 2026-12-20。

所有 Agent 的交互查询优先使用夜航社官方 `yehangshe` MCP，按[项目规则](../../AGENTS.md)选择工具。

- 查接口、参数和响应字段用 `search_datasets`，需要字段时传 `detail="shape"`。查当前权限、档位和配额用 `discover_datasets`。
- 需要实际数据时用专用工具或 `dataset_query`。如果 MCP 不支持该接口，说明覆盖限制，再按需查官方文档或 REST。自动采集继续直接使用 REST 和 WebSocket。
- 离线查阅和历史示例见[使用指南](../../specs/nightwatch/README.md)及[离线手册](../../specs/nightwatch/index.html)。引用快照时注明日期。

离线程序可读取 [catalog.json](../../specs/nightwatch/catalog.json)，正式响应约束可回查 [OpenAPI 快照](../../specs/nightwatch/openapi.json)。在仓库根目录执行以下示例可按命令查参数、按字段反查所有接口。

```python
import json
from pathlib import Path

kb = json.loads(Path("specs/nightwatch/catalog.json").read_text())
entries = kb["entries"]
item = entries["options.chain_greeks"]
print(item["tier"], item["units"], item["params"], item["examples"][0])
for name, entry in entries.items():
    for path, spec in entry["fields"].items():
        if path.endswith(".vanna"):
            print(name, entry["tier"], path, spec)
```

- Pro+ 包含 Pro。筛选 Pro+ 指仅列增量能力。订阅档位看 tier，采样时是否可用看 available。WS 频道不在 discover 中，不能依据 available 推断握手结果。
- 示例只保留首项。响应结构的证据保存在 fields 各项的 source，局部样本不能证明某字段永远存在。检查空值与计费时看 note 和 units。
- 官方接口变更后，所有 Agent 统一更新仓库内的 `specs/nightwatch/`，保持指南、JSON 和 HTML 内容一致。
