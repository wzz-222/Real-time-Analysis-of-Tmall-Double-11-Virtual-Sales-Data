# 双十一订单实时统计与 Redis 写入

基于 **Flink + Kafka + Redis** 的订单实时统计项目。

任务从 Kafka 主题 `order_result` 读取清洗后的商品级订单数据，完成订单去重、金额汇总、订单数统计、订单档位占比、每分钟订单量、品类销量 Top5、分品类品牌 Top5 等计算，并将结果写入 Redis。

---

## 目录结构

```text
flink-order-redis-stat/
├── README.md
├── pom.xml
├── .gitignore
├── data/
│   └── sample_order.json
├── docs/
│   └── architecture.png
└── src/
    └── main/
        ├── java/
        │   └── org/
        │       └── example/
        │           ├── FlinkKafkaOrderJob.java
        │           ├── deserialization/
        │           │   └── OrderRecordDeserializationSchema.java
        │           ├── entity/
        │           │   └── OrderRecord.java
        │           └── sink/
        │               ├── RedisData.java
        │               └── RedisSink.java
        └── resources/
            └── application.properties
```

### 文件说明

| 路径 | 作用 |
|---|---|
| `README.md` | 项目说明、架构图、运行方式和 Redis 指标说明 |
| `pom.xml` | Maven 依赖和打包配置 |
| `.gitignore` | 忽略 IDE、Maven、日志等不需要提交的文件 |
| `data/sample_order.json` | Kafka 输入消息示例 |
| `docs/architecture.png` | 项目数据流架构图 |
| `FlinkKafkaOrderJob.java` | Flink 作业入口，包含去重、聚合、窗口、TopN 等统计逻辑 |
| `OrderRecordDeserializationSchema.java` | 将 Kafka JSON 消息反序列化为 `OrderRecord` |
| `OrderRecord.java` | 输入订单数据模型 |
| `RedisData.java` | 统一封装 Redis 的 `string`、`zset`、`hash` 写入操作 |
| `RedisSink.java` | 自定义 Flink Sink，通过 Jedis 写入 Redis |
| `application.properties` | Kafka、Redis、主题等配置文件 |

---

## 项目架构

```text
Kafka: order_result
        │  JSON 字节数组
        ▼
OrderRecordDeserializationSchema
        │  反序列化并补充 eventTime
        ▼
OrderRecord
        │
        ▼
FlinkKafkaOrderJob
        ├── 按订单号去重
        ├── 总订单金额
        ├── 总订单数
        ├── 订单档位占比
        ├── 每分钟订单量
        ├── 品类销量 Top5
        └── 分品类品牌 Top5
        │  封装为 RedisData
        ▼
RedisSink
        │  SET / ZADD / HSET
        ▼
Redis
```

---

## 输入数据格式

Kafka 输入主题：

```text
order_result
```

消息示例：

```json
{
  "orderNo": "A20261111001",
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

`OrderRecord` 字段说明：

| 字段 | 类型 | 说明 |
|---|---|---|
| `orderNo` | `String` | 订单编号，用于订单去重 |
| `totalPrice` | `Long` | 订单总金额 |
| `goodsNo` | `String` | 商品编号 |
| `goodsCount` | `Integer` | 商品数量 |
| `goodsPrice` | `Integer` | 商品单价 |
| `goodsName` | `String` | 商品名称 |
| `goodsType` | `String` | 商品品类 |
| `orderSize` | `String` | 订单档位，如小额、中额、大额 |
| `brand` | `String` | 商品品牌 |
| `eventTime` | `Long` | 反序列化时写入的当前处理时间 |

> 当前 `eventTime` 是在反序列化阶段通过 `System.currentTimeMillis()` 写入的，并非从原始订单数据中解析得到。

---

## 统计需求与 Redis Key

| 统计需求 | Redis 数据结构 | Redis Key | 写入方式 |
|---|---|---|---|
| 总订单金额 | `string` | `stat:total_price_sum` | `SET` |
| 总唯一订单数 | `string` | `stat:total_order_count` | `SET` |
| 订单档位占比 | `hash` | `stat:order_size_ratio` | `HSET` |
| 每分钟订单量 | `string` | `stat:minute_cnt:{窗口结束时间}` | `SET` |
| 品类销量 Top5 | `zset` | `stat:goods_type_top5` | `ZADD` |
| 分品类品牌 Top5 | `zset` | `stat:type_brand_top5:{goodsType}` | `ZADD` |

### 总订单金额

```text
stat:total_price_sum
```

存储所有进入统计链路的订单金额累加值。

### 总订单数

```text
stat:total_order_count
```

使用 Flink `ValueState` 维护累计订单数量。

### 订单档位占比

```text
stat:order_size_ratio
```

Hash 的 field 为订单档位，value 为百分比字符串，例如：

```text
小额订单  45.20%
中额订单  35.80%
大额订单  19.00%
```

### 每分钟订单量

```text
stat:minute_cnt:{windowEnd}
```

使用 1 分钟滚动处理时间窗口统计订单数量。`{windowEnd}` 是窗口结束时间戳。

### 品类销量 Top5

```text
stat:goods_type_top5
```

ZSet 的 member 是商品品类，score 是该品类累计销量。

### 分品类品牌 Top5

```text
stat:type_brand_top5:{goodsType}
```

每个商品品类对应一个独立 ZSet，member 是品牌，score 是该品牌在当前品类下的累计销量。

---

## Redis 写入模型

`RedisData` 统一封装三种 Redis 操作：

```java
RedisData.ofString(redisKey, value);
RedisData.ofZSet(redisKey, member, score);
RedisData.ofHash(redisKey, field, value);
```

`RedisSink` 根据 `type` 执行对应命令：

| `type` | Redis 命令 |
|---|---|
| `string` | `SET key value` |
| `zset` | `ZADD key score member` |
| `hash` | `HSET key field value` |

对于 TopN 榜单，`RedisSink` 会在写入后通过 `ZREMRANGEBYRANK` 保留排名靠前的数据。

---

## 运行环境

建议环境：

- JDK 8 或 11；
- Maven 3.6+；
- Flink 1.17+；
- Kafka；
- Redis；
- Jedis 依赖。

需要提前准备：

1. Kafka 主题 `order_result`；
2. Redis 服务可正常访问；
3. 上游订单清洗任务已经向 `order_result` 写入数据；
4. 修改 Kafka、Redis 等连接配置。

当前配置位于 `FlinkKafkaOrderJob.main` 方法中：

```java
String kafkaBroker = "192.168.121.100:9092";
String kafkaTopic = "order_result";
String groupId = "double11-clean-group";
String redisHost = "121.196.233.16";
int redisPort = 6380;
String redisPwd = "";
```

生产环境建议改为从 `application.properties`、环境变量或 Flink 配置参数中读取，不要把真实地址和密码直接提交到 GitHub。

---

## 本地运行

### 方式一：IDE 运行

1. 使用 IDEA 打开项目；
2. 确认 Maven 依赖下载完成；
3. 运行 `FlinkKafkaOrderJob.main()`。

### 方式二：打包提交

```bash
mvn clean package
```

提交到 Flink：

```bash
flink run -c org.example.FlinkKafkaOrderJob flink-order-redis-stat-1.0-SNAPSHOT.jar
```

---

## 验证 Redis 结果

可以使用 `redis-cli` 查看：

```bash
# 总金额
GET stat:total_price_sum

# 总订单数
GET stat:total_order_count

# 订单档位占比
HGETALL stat:order_size_ratio

# 品类销量 Top5
ZRANGE stat:goods_type_top5 0 4 WITHSCORES REV

# 某个品类下的品牌 Top5
ZRANGE stat:type_brand_top5:数码 0 4 WITHSCORES REV
```

---

## 当前实现的注意事项

### 1. 订单去重是按订单号保留第一条

当前逻辑为：

```java
.keyBy(OrderRecord::getOrderNo)
.reduce((old, newData) -> old)
```

它会在同一个订单号的多条商品记录中保留第一条。如果一个订单包含多个商品，这种方式可能导致其他商品行丢失，也可能造成金额、销量等指标统计不完整。

如果目标是“订单级统计”，建议先按订单号聚合完整订单，再进行订单数、订单金额等指标计算；如果目标是“商品级统计”，则不应按订单号直接丢弃商品明细。

### 2. 总金额和订单数可能重复累计

当前统计依赖 `reduce` 和 `ValueState` 持续累加。若 Kafka 消息重复、任务重启后状态恢复或同一订单多次进入，可能出现重复计算。

生产环境可结合以下方式处理：

- Kafka 幂等生产；
- Flink Checkpoint 和状态后端；
- 按订单号去重后再聚合；
- 使用精确一次语义。

### 3. 全局聚合使用固定 Key

多个统计链路使用：

```java
.keyBy(value -> true)
```

这会把所有数据分配到同一个 key 中，适合演示，但并行度扩展能力有限。高吞吐场景下，可按品类、档位、时间窗口等维度拆分。

### 4. 每分钟订单量使用处理时间

当前窗口为：

```java
TumblingProcessingTimeWindows.of(Time.minutes(1))
```

它统计的是 Flink 处理时间，而不是订单事件时间。虽然 `OrderRecord` 中有 `eventTime` 字段，但当前没有配置事件时间 Watermark。

如果需要按订单发生时间统计，应使用：

- `WatermarkStrategy`；
- 事件时间窗口；
- 迟到数据处理策略。

### 5. Redis 连接管理

`RedisSink.open()` 中创建 Jedis 连接池和 Jedis 实例，`close()` 中关闭连接。并行度大于 1 时，每个 Flink 子任务都会创建自己的连接池，需要合理设置连接池大小和超时时间。

### 6. TopN 裁剪策略

ZSet 写入后使用：

```java
ZREMRANGEBYRANK key 5 -1
```

该命令保留排名前 5 的成员。如果存在大量相同分数，并列成员可能被裁剪，需要根据业务需求决定是否保留并列数据。

---

## 后续可优化方向

- 将 Kafka、Redis 地址、主题、消费组等配置外置；
- 增加单元测试和集成测试；
- 增加异常数据、空字段、非法金额等场景的处理；
- 引入事件时间和 Watermark；
- 完善订单级与商品级指标的区分；
- 增加 Redis 写入失败重试和死信队列；
- 使用 Redis Pipeline 或批量写入提升吞吐；
- 增加监控指标，如消费延迟、处理条数、Redis 写入失败数。

---

## 技术栈

- Java
- Apache Flink
- Apache Kafka
- Redis
- Jedis
- Fastjson
- Maven

---

## License

本项目仅用于学习和演示。生产环境使用前，请根据实际业务需求验证数据一致性、容错能力和性能表现。
