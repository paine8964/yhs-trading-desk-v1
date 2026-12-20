# 夜航社 API 离线检索

适用模块为 collector、relay、core。快照日期为 2026-12-20。

先看 [使用指南](../../specs/nightwatch/README.md) 或在浏览器打开 [离线手册](../../specs/nightwatch/index.html)。查询已有字段、示例、参数与计量规则无需访问 API。手册内置数据，单独复制 HTML 文件也可搜索。

程序优先用 [catalog.json](../../specs/nightwatch/catalog.json)，正式响应约束可回查 [OpenAPI](../../specs/nightwatch/openapi.json)。在仓库根目录执行以下示例可按命令查参数、按字段反查所有接口。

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
- 对时效性问题区分快照和当前事实。仅在需要当前行情、权限、未记录字段或更新规范时重新查询。
