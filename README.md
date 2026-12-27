# TmaoDouble11
Real-time Analysis of Tmall Double 11 Virtual Sales Data
# 双十一订单实时统计与可视化系统

本项目基于 **Flink + Kafka + Redis + Spring Boot**，实现订单数据清洗、实时统计、结果存储和大屏接口查询。

## 项目流程

```text
模拟数据生成 Jar
→ Kafka 原始订单
→ Flink 清洗与拆单
→ Kafka 清洗结果
→ Flink 聚合统计
→ Redis
→ Spring Boot 查询接口
→ 前端大屏展示
