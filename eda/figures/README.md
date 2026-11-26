# EDA 补充图（Figure 6–8）

数据：2012–2024 年 156 个 Impo CSV，样本为月份有效且重量、FOB、运费均为正的 41,380,303 条记录（与组员 EDA 口径一致，年度比例完全吻合）。

复现：

```bash
.venv/bin/python eda/ingest_core.py           # 生成 eda/cache/core.parquet（约 2 分钟）
.venv/bin/python eda/core_figures.py          # 重画 Figure 1–5（统一风格）
.venv/bin/python eda/supplementary_figures.py # 生成 Figure 6–8 和汇总表
.venv/bin/python eda/build_report.py          # 生成 eda/report/Colombia_Customs_EDA.html
```

| 图 | 对应研究问题 | 文件 |
|---|---|---|
| Figure 6 | RQ2 跨期预测：物流信息能否在货值、重量之外改善预测 | `fig6_scale_relationship.png` |
| Figure 7 | RQ1 成本差异：运费负担如何随国家、入境地变化 | `fig7_country_entry_burden.png` |
| Figure 8 | RQ3 成本复核：通道级基准是否有足够样本 | `fig8_channel_support.png` |

## Figure 6 · RQ2 规模关系

- 对数运费与对数 FOB 的相关系数 r = 0.86，与对数重量的 r = 0.83，说明“规模基线模型”是合理的起点。
- 同样规模下的离散度很大：FOB 约 3,000 美元的记录，第 90 百分位运费约是第 10 百分位的 24 倍。这部分就是物流信息还有空间解释的残差。
- 面板 C：在相同 FOB 下，不同运输方式的中位运费曲线明显不同。大额货物里，海运贴近整体 5.4% 的参考线，空运和 code 3 更低。这直接说明加入运输方式等物流特征是有必要的。
- 图底部 0.01–0.04 美元有几条水平带，说明存在大量取整或占位的极小运费值。建模时需要单独标记，不要直接当作真实运费。

## Figure 7 · RQ1 国家与入境地

- 来源国：前 12 个国家合计占 FOB 的 78%。运费负担从法国 2.0%、墨西哥 3.3% 到韩国 7.3%、阿根廷 8.2%，相差 4 倍。中国占 FOB 的 21%，负担 6.8%，高于整体的 5.4%；美国占 26%，负担 4.7%。
- 入境地：前 10 个合计占 FOB 的 99%。太平洋港口 Buenaventura 为 7.1%，加勒比港口 Cartagena 为 5.1%、Santa Marta 为 3.8%；内陆的 Bogotá（以空运为主）为 3.9%。
- 解读边界：这些差异同时包含商品结构和运输方式的差异（例如远东货物多为海运、高重量），不能直接解释为某条航线更贵。它支持的是“基准必须按国家和入境地分组”。

## Figure 8 · RQ3 通道样本支持度

- 按“来源国 × 入境地 × 运输方式 × 年份”共有 25,641 个通道-年，中位数只有 18 条记录。
- 56% 的通道-年少于 30 条记录，但它们只占 0.2% 的记录和 0.9% 的 FOB；超过 1,000 条的通道只占 12%，却覆盖了 95% 的记录。
- 含义：复核阈值可以在大通道上直接按通道估计，覆盖绝大部分记录；小通道必须回退到“HS2 × 运输方式”等较粗的分组，并在复核清单里注明使用的是哪一级分组。

## 说明

- 图中 Road 即 VIATRANS=3：抽查发现 VIATRANS=3 的记录主要发往 Bogotá、发运国多为中国和美国，更可能代表到达报关地的最后一程运输方式，而不是国际段运输方式，需对照 DANE 字典确认。
- 各图对应的汇总表（`fig6_binned_quantiles.csv`、`fig7_*.csv`、`fig8_bucket_shares.csv`、`supplementary_stats.csv`）在同一目录；`country_check.csv` 是用出口城市验证国家代码的依据。
