# 双十一订单实时统计与可视化系统

本项目基于 **Flink + Flume + Kafka + Redis + Spring Boot**，实现订单数据清洗、实时统计、结果存储和大屏接口查询。

## 项目流程

```text
运行Jar包生成模拟数据
→ Flume 采集日志数据
→ Kafka 原始订单
→ Flink 清洗与拆单
→ Kafka 清洗结果
→ Flink 聚合统计
→ Redis
→ Spring Boot 查询接口
→ 前端大屏展示
