package xuwei.controller;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.ScanParams;
import redis.clients.jedis.ScanResult;
import redis.clients.jedis.Tuple;
import xuwei.utils.RedisUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;


//-------------

@RestController
@RequestMapping("/v1")
public class DataController {
    private static final Logger logger = LoggerFactory.getLogger(DataController.class);

    // ====================== 1. 总成交额 数字翻牌器 stat:total_price_sum String ======================
    @GetMapping("/getTotalPriceSum")
    public JSONObject getTotalPriceSum() {
        JSONObject res = new JSONObject();
        res.put("status", 0);
        res.put("msg", "");
        res.put("data", 0);
        Jedis jedis = null;
        try {
            jedis = RedisUtils.getJedis();
            String val = jedis.get("stat:total_price_sum");
            if (val != null) {
                // 转数字，适配翻牌器
                res.put("data", new BigDecimal(val));
            }
        } catch (Exception e) {
            res.put("msg", "读取总成交额失败");
            logger.error("getTotalPriceSum", e);
        } finally {
            if (jedis != null) RedisUtils.returnResource(jedis);
        }
        return res;
    }

    // ====================== 2. 总订单数 数字翻牌器 stat:total_order_count String ======================
    @GetMapping("/getTotalOrderCount")
    public JSONObject getTotalOrderCount() {
        JSONObject res = new JSONObject();
        res.put("status", 0);
        res.put("msg", "");
        res.put("data", 0);
        Jedis jedis = null;
        try {
            jedis = RedisUtils.getJedis();
            String val = jedis.get("stat:total_order_count");
            if (val != null) {
                res.put("data", new BigDecimal(val));
            }
        } catch (Exception e) {
            res.put("msg", "读取总订单数失败");
            logger.error("getTotalOrderCount", e);
        } finally {
            if (jedis != null) RedisUtils.returnResource(jedis);
        }
        return res;
    }

    // ====================== 3. 订单占比 环形饼图 stat:order_size_ratio Hash ======================
    @GetMapping("/getOrderSizeRatio")
    public JSONObject getOrderSizeRatio() {
        JSONObject res = new JSONObject();
        res.put("status", 0);
        res.put("msg", "");
        JSONArray dataArr = new JSONArray();
        Jedis jedis = null;
        try {
            jedis = RedisUtils.getJedis();
            Map<String, String> hashMap = jedis.hgetAll("stat:order_size_ratio");
            for (Map.Entry<String, String> entry : hashMap.entrySet()) {
                JSONObject item = new JSONObject();
                item.put("name", entry.getKey());
                // 去除%符号，转数字
                String numStr = entry.getValue().replace("%", "");
                item.put("value", new BigDecimal(numStr));
                dataArr.add(item);
            }
            res.put("data", dataArr);
        } catch (Exception e) {
            res.put("msg", "读取订单占比失败");
            logger.error("getOrderSizeRatio", e);
        } finally {
            if (jedis != null) RedisUtils.returnResource(jedis);
        }
        return res;
    }

    // ====================== 4. 分钟时间戳 柱状图 stat:minute_cnt前缀批量时间戳key ======================
    // ====================== 每分钟订单柱状图 仅取最近1小时数据 匹配Sugar标准格式 ======================
    @GetMapping("/getMinuteCntBar")
    public JSONObject getMinuteOrderBar() {
        JSONObject res = new JSONObject();
        res.put("status", 0);
        res.put("hitSugarSelf", true);
        res.put("msg", "");

        JSONObject dataRoot = new JSONObject();
        JSONArray categories = new JSONArray();
        JSONArray seriesArr = new JSONArray();

        // 系列：新增订单数
        JSONObject seriesItem = new JSONObject();
        seriesItem.put("name", "新增订单数");
        JSONArray seriesData = new JSONArray();

        Jedis jedis = null;
        try {
            jedis = RedisUtils.getJedis();
            // 有序map：key=时间戳long，value=订单数，自动升序
            TreeMap<Long, Integer> timeOrderMap = new TreeMap<>();

            // 当前毫秒时间戳
            long nowTs = System.currentTimeMillis();
            // 1小时毫秒数：60 * 60 * 1000
            long oneHourAgoTs = nowTs - 3600 * 1000;

            // 游标使用int，兼容旧版Jedis scan(int, ScanParams)
            int cursor = 0;
            ScanParams scanParams = new ScanParams().match("stat:minute_cnt:*").count(100);
            do {
                ScanResult<String> scanResult = jedis.scan(cursor, scanParams);
                // 接收返回游标（过时警告保留，不影响运行）
                cursor = scanResult.getCursor();
                List<String> keyList = scanResult.getResult();
                for (String redisKey : keyList) {
                    // 截取时间戳 stat:minute_cnt:1783945620000 → 1783945620000
                    String tsStr = redisKey.split(":")[2];
                    long timeStamp = Long.parseLong(tsStr);

                    // 过滤：只保留最近1小时内的数据
                    if (timeStamp < oneHourAgoTs) {
                        continue;
                    }

                    // 获取当前分钟订单数
                    String orderNumStr = jedis.get(redisKey);
                    int orderNum = orderNumStr == null ? 0 : Integer.parseInt(orderNumStr);
                    timeOrderMap.put(timeStamp, orderNum);
                }
            } while (cursor != 0);

            // 时间格式化 HH:mm
            DateTimeFormatter formatter = DateTimeFormatter.ofPattern("HH:mm");
            for (Map.Entry<Long, Integer> entry : timeOrderMap.entrySet()) {
                long ts = entry.getKey();
                LocalDateTime dateTime = Instant.ofEpochMilli(ts)
                        .atZone(ZoneId.systemDefault())
                        .toLocalDateTime();
                String timeStr = dateTime.format(formatter);
                categories.add(timeStr);
                seriesData.add(entry.getValue());
            }

            seriesItem.put("data", seriesData);
            seriesArr.add(seriesItem);
            dataRoot.put("categories", categories);
            dataRoot.put("series", seriesArr);
            res.put("data", dataRoot);

        } catch (Exception e) {
            res.put("msg", "查询分钟订单柱状图失败");
            logger.error("getMinuteOrderBar", e);
            dataRoot.put("categories", new JSONArray());
            dataRoot.put("series", new JSONArray());
            res.put("data", dataRoot);
        } finally {
            if (jedis != null) RedisUtils.returnResource(jedis);
        }
        return res;
    }

    // ====================== 5. 商品品类TOP5 表格 stat:goods_type_top5 ZSet ======================
    @GetMapping("/getGoodsTypeTable")
    public JSONObject getGoodsTypeTable() {
        JSONObject res = new JSONObject();
        res.put("status", 0);
        res.put("msg", "");
        JSONObject dataObj = new JSONObject();
        // 表头columns
        JSONArray columns = new JSONArray();
        JSONObject col1 = new JSONObject();
        col1.put("id", "goodsName");
        col1.put("name", "商品品类");
        col1.put("textAlign", "center");
        JSONObject col2 = new JSONObject();
        col2.put("id", "sales");
        col2.put("name", "销量");
        col2.put("textAlign", "center");
        columns.add(col1);
        columns.add(col2);
        dataObj.put("columns", columns);

        // 行数据rows
        JSONArray rows = new JSONArray();
        Jedis jedis = null;
        try {
            jedis = RedisUtils.getJedis();
            Set<Tuple> topSet = jedis.zrevrangeWithScores("stat:goods_type_top5", 0, 4);
            for (Tuple tuple : topSet) {
                JSONObject row = new JSONObject();
                row.put("goodsName", tuple.getElement());
                row.put("sales", tuple.getScore());
                rows.add(row);
            }
            dataObj.put("rows", rows);
            res.put("data", dataObj);
        } catch (Exception e) {
            res.put("msg", "读取商品品类TOP5失败");
            logger.error("getGoodsTypeTable", e);
        } finally {
            if (jedis != null) RedisUtils.returnResource(jedis);
        }
        return res;
    }

    // ====================== 6. 空调TOP5 表格 stat:type_bread_top5_air ZSet ======================
    /**
     * 通用品牌TOP5表格接口
     * 路径：/v1/getBrandTop5Table
     * 参数category：冰箱/厨具/女装/家具/手机/洗衣机/电脑/电视/空调
     */
    @GetMapping("/getBrandTop5Table")
    public JSONObject getBrandTop5Table(@RequestParam String category) {
        JSONObject res = new JSONObject();
        res.put("status", 0);
        res.put("msg", "");
        JSONObject dataObj = new JSONObject();
        // 表头
        JSONArray columns = new JSONArray();
        JSONObject col1 = new JSONObject();
        col1.put("id", "brand");
        col1.put("name", "品牌");
        col1.put("textAlign", "center");
        JSONObject col2 = new JSONObject();
        col2.put("id", "sales");
        col2.put("name", "销量");
        col2.put("textAlign", "center");
        columns.add(col1);
        columns.add(col2);
        dataObj.put("columns", columns);

        JSONArray rows = new JSONArray();
        Jedis jedis = null;
        try {
            jedis = RedisUtils.getJedis();
            // 拼接完整redis key
            String redisKey = "stat:type_brand_top5:" + category;
            // 取前5名，分数倒序
            Set<Tuple> top5 = jedis.zrevrangeWithScores(redisKey, 0, 4);
            for (Tuple tuple : top5) {
                JSONObject row = new JSONObject();
                row.put("brand", tuple.getElement());
                row.put("sales", tuple.getScore());
                rows.add(row);
            }
            dataObj.put("rows", rows);
            res.put("data", dataObj);
        } catch (Exception e) {
            res.put("msg", "查询["+category+"]品牌排行失败");
            logger.error("getBrandTop5Table", e);
        } finally {
            if (jedis != null) RedisUtils.returnResource(jedis);
        }
        return res;
    }

    // 连通测试接口
    @GetMapping("/t1")
    public String test(@RequestParam String name) {
        return "hello," + name;
    }
}