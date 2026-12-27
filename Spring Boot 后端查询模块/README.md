## 后端查询模块

后端查询模块由 `Application.java`、`DataController.java` 和 `RedisUtils.java` 三个文件组成。该模块基于 Spring Boot 构建，负责从 Redis 中读取 Flink 计算后的统计结果，并通过 HTTP 接口返回给前端大屏或图表组件。

### 目录结构

```text
src/main/java/xuwei/
├── Application.java
├── controller/
│   └── DataController.java
└── utils/
    └── RedisUtils.java
```

### 文件说明

| 文件 | 所在层级 | 功能说明 | 主要用途 |
|---|---|---|---|
| `Application.java` | Spring Boot 启动类 | 启动 Spring Boot 应用，加载自动配置和 Controller 组件 | 作为后端服务的程序入口 |
| `DataController.java` | Controller 接口层 | 定义 HTTP 接口，从 Redis 查询数据，并组装成前端需要的 JSON 格式 | 为前端大屏提供成交额、订单数、订单占比、分钟订单量、品类 Top5、品牌 Top5 等数据 |
| `RedisUtils.java` | Redis 工具类 | 创建并管理 Jedis 连接池，提供获取连接和归还连接的方法 | 供 `DataController` 安全、高效地访问 Redis |

### 调用关系

```text
前端页面 / 图表组件
        │
        │ HTTP 请求
        ▼
DataController.java
        │
        │ 调用 RedisUtils 获取连接
        ▼
RedisUtils.java
        │
        │ Jedis 连接池
        ▼
Redis
```

### 各文件详细说明

#### 1. Application.java

`Application.java` 是 Spring Boot 项目的启动入口。

```java
@SpringBootApplication
public class Application {
    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
    }
}
```

- `@SpringBootApplication` 表示这是一个 Spring Boot 应用；
- `main` 方法用于启动内嵌 Web 服务器；
- 启动后，Spring Boot 会自动扫描并加载 `DataController` 等组件。

#### 2. DataController.java

`DataController.java` 是后端的接口控制层，使用 `@RestController` 和 `@RequestMapping("/v1")` 定义接口。

主要接口如下：

| 接口路径 | 功能 | Redis 数据结构 |
|---|---|---|
| `/v1/getTotalPriceSum` | 查询总成交额 | `String` |
| `/v1/getTotalOrderCount` | 查询总订单数 | `String` |
| `/v1/getOrderSizeRatio` | 查询订单档位占比 | `Hash` |
| `/v1/getMinuteCntBar` | 查询最近一小时每分钟订单量 | 多个 `String` |
| `/v1/getGoodsTypeTable` | 查询商品品类销量 Top5 | `ZSet` |
| `/v1/getBrandTop5Table` | 查询指定品类下的品牌 Top5 | `ZSet` |
| `/v1/t1` | 接口连通性测试 | 无 |

该文件会根据不同接口执行对应的 Redis 操作，例如：

- `GET`：读取普通字符串；
- `HGETALL`：读取 Hash 结构；
- `SCAN`：批量查找 `stat:minute_cnt:*` 相关 Key；
- `ZREVRANGEWITHSCORES`：按分数倒序获取 TopN 数据。

查询完成后，数据会被封装成统一的 JSON 响应格式：

```json
{
  "status": 0,
  "msg": "",
  "data": {}
}
```

其中：

- `status` 表示接口状态；
- `msg` 表示错误信息；
- `data` 表示实际返回的数据。

#### 3. RedisUtils.java

`RedisUtils.java` 是 Redis 连接池工具类。

```java
private static JedisPool pool;

static {
    JedisPoolConfig config = new JedisPoolConfig();
    config.setMaxTotal(20);
    pool = new JedisPool(config, "127.0.0.1", 6380);
}

public static Jedis getJedis() {
    return pool.getResource();
}

public static void returnResource(Jedis jedis) {
    if (jedis != null) {
        jedis.close();
    }
}
```

其主要功能包括：

- 在类加载时创建 `JedisPool` 连接池；
- 最多允许 20 个 Redis 连接；
- `getJedis()` 从连接池中获取连接；
- `returnResource()` 将连接关闭并归还到连接池。

### 模块用途

该模块用于构建实时数据大屏的后端查询服务。Flink 负责实时计算并将统计结果写入 Redis，Spring Boot 后端负责从 Redis 中读取这些结果，并通过 RESTful API 提供给前端页面。

完整数据链路如下：

```text
Kafka 原始订单
    ↓
Flink 清洗、聚合、TopN 计算
    ↓
Redis 保存统计结果
    ↓
Spring Boot DataController 查询数据
    ↓
前端大屏、图表和表格展示
```

### 注意事项

- `RedisUtils` 中的 Redis 地址和端口目前写死为 `127.0.0.1:6380`，生产环境建议改为配置文件读取。
- `DataController` 中直接使用 Jedis 操作 Redis，后续可以抽取 Service 层，使 Controller 只负责参数接收和响应返回。
- 分钟订单量接口使用 `SCAN` 扫描 `stat:minute_cnt:*`，当 Key 数量较多时可能影响查询性能。
- 前端与后端部署在不同端口时，需要配置跨域访问。
