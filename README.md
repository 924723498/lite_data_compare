# Lite Data Compare

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python Version](https://img.shields.io/badge/python-3.7+-blue.svg)](https://www.python.org/downloads/)

A lightweight tool for comparing data between PostgreSQL and Apache Doris databases, checking data completeness and consistency after ETL processes.

轻量级数据比对工具，用于比对PostgreSQL和Doris之间的数据采集情况，检查数据完整性和一致性。

## 功能特性

- ✅ 支持多库比对（sell, finance等）
- ✅ 自动表名映射（PG表名 → ods_{表名}_di）
- ✅ 表级比对（检查哪些表已采集/未采集）
- ✅ 数据量比对（检查数据量差异）
- ✅ 指定时间点比对（基于update_time字段）
- ✅ 生成详细报告（控制台 + CSV）
- ✅ 支持将结果保存到Doris表（可选）

## 快速开始

### 安装依赖

```bash
pip install -r requirements.txt
```

### 配置

复制配置文件示例并修改：

```bash
cp config.json.example config.json
```

编辑 `config.json` 文件，填入您的数据库连接信息。

## 配置说明

编辑 `config.json` 文件，配置数据库连接信息：

```json
{
  "postgresql": {
    "host": "pg_host",
    "port": 5432,
    "user": "username",
    "password": "password",
    "schema": "T001",
    "databases": ["sell", "finance"]
  },
  "doris": {
    "host": "doris_host",
    "port": 9030,
    "user": "username",
    "password": "password"
  },
  "result_table": {
    "database": "lite_data_compare",
    "table": "data_compare_result"
  }
}
```

**注意**：
- `schema`: PostgreSQL的schema名称，默认为"T001"。如果您的PG数据库使用其他schema，请修改此配置。
- `databases`: PostgreSQL的数据库列表，每个数据库都会使用相同的schema进行比对。
- `result_table`: 结果表配置（可选），用于指定保存比对结果的Doris数据库和表名。如果使用`--save-to-doris`参数，此配置为必需。

## 使用方法

### 基本用法

```bash
python lite_data_compare.py \
  --config config.json \
  --time-point "2024-01-01 00:00:00"
```

### 完整参数

```bash
python lite_data_compare.py \
  --config config.json \
  --time-point "2024-01-01 00:00:00" \
  --time-column update_time \
  --output report.csv
```

### 保存结果到Doris表

```bash
python lite_data_compare.py \
  --config config.json \
  --time-point "2024-01-01 00:00:00" \
  --save-to-doris
```

使用 `--save-to-doris` 参数时，比对结果会保存到Doris表中（同时仍会生成CSV文件）。结果表会在首次使用时自动创建。

### 参数说明

- `--config, -c`: 配置文件路径（必需）
- `--time-point, -t`: 比对时间点，格式：YYYY-MM-DD HH:MM:SS（必需）
- `--time-column`: 时间字段名，默认：update_time
- `--output, -o`: 输出CSV文件路径，默认：report.csv
- `--save-to-doris`: 是否保存结果到Doris表（可选）。需要配置文件中包含`result_table`配置项

## 输出说明

### 控制台输出

```
============================================================
📊 数据量比对报告
============================================================

【库: sell】
比对时间点: 2024-01-01 00:00:00
总表数: 12
已采集表: 10个
未采集表: 2个
  未采集表列表: table_x, table_y
数据量一致: 8个
数据量差异: 2个
  差异表详情:
    - table_a: PG=1000, Doris=950, 差异=-50
    - table_b: PG=2000, Doris=2100, 差异=100
```

### CSV报告

生成的CSV文件包含以下列：

| 列名 | 说明 |
|------|------|
| 库名 | PostgreSQL数据库名 |
| Schema | PostgreSQL的schema名称 |
| PG表名 | PostgreSQL表名 |
| Doris库名 | Doris库名（ods_{库名}） |
| Doris表名 | Doris表名（ods_{表名}_di） |
| 是否采集 | 是/否 |
| PG数据量 | PostgreSQL数据量 |
| Doris数据量 | Doris数据量 |
| 差异 | 数据量差异（PG - Doris） |
| 状态 | 未采集/一致/差异/字段不存在或统计失败 |

### Doris结果表

当使用 `--save-to-doris` 参数时，结果会保存到Doris表中。表结构如下：

| 列名 | 类型 | 说明 |
|------|------|------|
| id | BIGINT | 自增主键 |
| database_name | VARCHAR(100) | PostgreSQL数据库名 |
| schema_name | VARCHAR(100) | PostgreSQL的schema名称 |
| pg_table_name | VARCHAR(200) | PostgreSQL表名 |
| doris_database_name | VARCHAR(100) | Doris库名 |
| doris_table_name | VARCHAR(200) | Doris表名 |
| is_collected | VARCHAR(10) | 是否采集（是/否） |
| pg_count | BIGINT | PostgreSQL数据量 |
| doris_count | BIGINT | Doris数据量 |
| diff_count | BIGINT | 数据量差异 |
| status | VARCHAR(50) | 状态 |
| check_time | DATETIME | 核对时间（比对时间点） |
| insert_time | DATETIME | 数据插入时间 |

**注意**：
- 结果表会在首次使用时自动创建
- 使用批量写入方式，提高写入性能
- 每次运行都会插入新的记录，不会覆盖历史数据

## 表名映射规则

- **库名映射**：`{pg库名}` → `ods_{pg库名}`
- **表名映射**：`{pg表名}` → `ods_{pg表名}_di`
- **完整表名**：`ods_{pg库名}.ods_{pg表名}_di`

示例：
- `sell.table1` → `ods_sell.ods_table1_di`
- `finance.order` → `ods_finance.ods_order_di`

## 注意事项

1. 确保PostgreSQL和Doris数据库可访问
2. 确保有足够的权限查询表结构和数据
3. 比对时间点格式必须正确：`YYYY-MM-DD HH:MM:SS`
4. 如果表没有`update_time`字段，该表会被标记为"字段不存在或统计失败"
5. 大表统计可能需要较长时间，请耐心等待

## 常见问题

### Q: 连接数据库失败？
A: 检查配置文件中的连接信息是否正确，确保网络可达。

### Q: 某些表显示"字段不存在或统计失败"？
A: 检查该表是否存在`update_time`字段，或者使用`--time-column`参数指定正确的时间字段名。

### Q: 比对速度慢？
A: 大表统计需要时间，这是正常现象。可以考虑在非高峰期运行。

## 开发

### 项目结构

```
lite-data-compare/
├── lite_data_compare.py    # 主程序文件
├── config.json.example      # 配置文件示例
├── requirements.txt         # Python依赖包
├── README.md               # 项目文档
├── LICENSE                 # 许可证文件
└── .gitignore             # Git忽略文件
```

### 依赖要求

- Python 3.7+
- psycopg2-binary 2.9.9+
- pymysql 1.1.0+

## 贡献

欢迎提交 Issue 和 Pull Request！

### 贡献流程

1. Fork 本项目
2. 创建特性分支 (`git checkout -b feature/AmazingFeature`)
3. 提交更改 (`git commit -m 'Add some AmazingFeature'`)
4. 推送到分支 (`git push origin feature/AmazingFeature`)
5. 开启 Pull Request

## 许可证

本项目采用 MIT 许可证 - 查看 [LICENSE](LICENSE) 文件了解详情。

## 作者

Lite Data Compare Contributors

## 致谢

- 感谢所有为本项目做出贡献的开发者
- 感谢 Apache Doris 和 PostgreSQL 社区

## 更新日志

### v1.0.0 (2024)

- 初始版本发布
- 支持 PostgreSQL 和 Doris 数据比对
- 支持多数据库、多 schema 比对
- 支持自定义表名映射
- 支持结果保存到 CSV 和 Doris 表
- 支持 row_kind 字段过滤（仅统计插入和更新记录）

