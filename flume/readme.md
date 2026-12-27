# 双十一订单实时清洗（Flink）

基于 Flink + Kafka 的订单数据实时清洗任务：消费原始订单，
过滤脏数据、按金额分档、拆分商品明细、提取品牌，结果写回 Kafka。

## 数据流

raw_order(Kafka) → Flink 清洗/拆单/打标 → order_result(Kafka)

## 目录结构
```
src/main/java/com/realtime/ 
 ├── Double11StreamJob.java   # Flink 作业入口，含清洗逻辑
 └── entity/
    ├── OrderMain.java       # 订单主表（输入）
    ├── OrderDetail.java     # 订单明细（输入）
    └── OrderResultDTO.java  # 清洗结果（输出）
```
## 输入输出

- 输入主题：raw_order
- 输出主题：order_result

## 运行方式

1. 启动 Kafka，创建 raw_order、order_result 主题
2. 修改代码中的 broker 地址（当前为 192.168.121.100:9092）
3. 提交 Flink 作业或本地运行 main 方法

## 输入 JSON 示例
```
{
  "orderNo": "A001",
  "totalPrice": 2599,
  "detal": [
    {
      "goodsNo": "G001",
      "goodsCount": 1,
      "goodsPrice": 2599,
      "goodsName": "华为 Mate60 手机",
      "goodsType": "数码"
    }
  ]
}
```
## 输出 JSON 示例
```
{
  "orderNo": "A001",
  "totalPrice": 2599,
  "goodsNo": "G001",
  "goodsCount": 1,
  "goodsPrice": 2599,
  "goodsName": "华为 Mate60 手机",
  "goodsType": "数码",
  "orderSize": "中额订单",
  "brand": "华为"
}
```
