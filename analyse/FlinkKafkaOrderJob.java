package org.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.util.Collector;
import org.example.deserialization.OrderRecordDeserializationSchema;
import org.example.entity.OrderRecord;
import org.example.sink.RedisData;
import org.example.sink.RedisSink;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class FlinkKafkaOrderJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(5000);
        env.setParallelism(1);

        // 配置区
        String kafkaBroker = "192.168.121.100:9092";
        String kafkaTopic = "order_result";
        String groupId = "double11-clean-group";
        String redisHost = "121.196.233.16";
        int redisPort = 6380;
        String redisPwd = "";

        KafkaSource<OrderRecord> kafkaSource = KafkaSource.<OrderRecord>builder()
                .setBootstrapServers(kafkaBroker)
                .setTopics(kafkaTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new OrderRecordDeserializationSchema())
                .build();

        DataStream<OrderRecord> kafkaStream = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka订单数据源");

        // 按orderNo去重
        SingleOutputStreamOperator<OrderRecord> distinctStream = kafkaStream
                .keyBy(new KeySelector<OrderRecord, String>() {
                    @Override
                    public String getKey(OrderRecord value) throws Exception {
                        return value.getOrderNo();
                    }
                })
                .reduce((old, newData) -> old);

        RedisSink redisSink = new RedisSink(redisHost, redisPort, redisPwd);

        // ========== 需求1：总订单总价 String stat:total_price_sum ==========
        distinctStream
                .keyBy(new KeySelector<OrderRecord, Boolean>() {
                    @Override
                    public Boolean getKey(OrderRecord value) {
                        return true;
                    }
                })
                .reduce((r1, r2) -> {
                    r1.setTotalPrice(r1.getTotalPrice() + r2.getTotalPrice());
                    return r1;
                })
                .map(record -> RedisData.ofString("stat:total_price_sum", record.getTotalPrice().toString()))
                .addSink(redisSink);

        // ========== 需求2：goodsType全局销量Top5（不清空，永久保留5条） ==========
        distinctStream
                .flatMap(new FlatMapFunction<OrderRecord, Tuple2<String, Integer>>() {
                    @Override
                    public void flatMap(OrderRecord record, Collector<Tuple2<String, Integer>> out) throws Exception {
                        out.collect(Tuple2.of(record.getGoodsType(), record.getGoodsCount()));
                    }
                })
                .keyBy(new KeySelector<Tuple2<String, Integer>, Boolean>() {
                    @Override
                    public Boolean getKey(Tuple2<String, Integer> value) {
                        return true;
                    }
                })
                .process(new ProcessFunction<Tuple2<String, Integer>, RedisData>() {
                    private transient MapState<String, Integer> typeTotalSalesMap;

                    @Override
                    public void open(Configuration parameters) {
                        MapStateDescriptor<String, Integer> desc = new MapStateDescriptor<>("typeTotalSalesMap", Types.STRING, Types.INT);
                        typeTotalSalesMap = getRuntimeContext().getMapState(desc);
                    }

                    @Override
                    public void processElement(Tuple2<String, Integer> val, Context ctx, Collector<RedisData> out) throws Exception {
                        String typeName = val.f0;
                        int cnt = val.f1;
                        int total = typeTotalSalesMap.contains(typeName) ? typeTotalSalesMap.get(typeName) + cnt : cnt;
                        typeTotalSalesMap.put(typeName, total);

                        List<Tuple2<String, Integer>> allTypeSales = new ArrayList<>();
                        for (Map.Entry<String, Integer> entry : typeTotalSalesMap.entries()) {
                            allTypeSales.add(Tuple2.of(entry.getKey(), entry.getValue()));
                        }
                        allSortDesc(allTypeSales);
                        int topN = Math.min(5, allTypeSales.size());
                        // 只循环输出member更新分数，不再清空zset
                        for (int i = 0; i < topN; i++) {
                            Tuple2<String, Integer> item = allTypeSales.get(i);
                            out.collect(RedisData.ofZSet("stat:goods_type_top5", item.f0, item.f1));
                        }
                    }
                })
                .addSink(redisSink);

        // ========== 需求3：总唯一订单数 String stat:total_order_count ==========
        distinctStream
                .keyBy(new KeySelector<OrderRecord, Boolean>() {
                    @Override
                    public Boolean getKey(OrderRecord value) {
                        return true;
                    }
                })
                .process(new ProcessFunction<OrderRecord, RedisData>() {
                    private transient ValueState<Long> countState;

                    @Override
                    public void open(Configuration parameters) {
                        countState = getRuntimeContext().getState(
                                new ValueStateDescriptor<>("orderCnt", Types.LONG, 0L)
                        );
                    }

                    @Override
                    public void processElement(OrderRecord val, Context ctx, Collector<RedisData> out) throws Exception {
                        long cnt = countState.value() + 1;
                        countState.update(cnt);
                        out.collect(RedisData.ofString("stat:total_order_count", String.valueOf(cnt)));
                    }
                })
                .addSink(redisSink);

        // ========== 需求4：订单档位占比 Hash stat:order_size_ratio ==========
        distinctStream
                .keyBy(new KeySelector<OrderRecord, Boolean>() {
                    @Override
                    public Boolean getKey(OrderRecord value) {
                        return true;
                    }
                })
                .process(new ProcessFunction<OrderRecord, RedisData>() {
                    private transient MapState<String, Long> sizeMap;

                    @Override
                    public void open(Configuration parameters) {
                        sizeMap = getRuntimeContext().getMapState(
                                new MapStateDescriptor<>("sizeStat", Types.STRING, Types.LONG)
                        );
                    }

                    @Override
                    public void processElement(OrderRecord val, Context ctx, Collector<RedisData> out) throws Exception {
                        String size = val.getOrderSize();
                        Long num = sizeMap.get(size);
                        sizeMap.put(size, num == null ? 1L : num + 1);
                        long total = 0;
                        for (Long v : sizeMap.values()) total += v;
                        for (Map.Entry<String, Long> entry : sizeMap.entries()) {
                            double ratio = entry.getValue() * 100.0 / total;
                            String ratioStr = String.format("%.2f%%", ratio);
                            out.collect(RedisData.ofHash("stat:order_size_ratio", entry.getKey(), ratioStr));
                        }
                    }
                })
                .addSink(redisSink);

        // ========== 需求5 每分钟订单量 String stat:minute_cnt:{窗口结束时间} ==========
        distinctStream
                .keyBy(new KeySelector<OrderRecord, Boolean>() {
                    @Override
                    public Boolean getKey(OrderRecord value) {
                        return true;
                    }
                })
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .process(new ProcessWindowFunction<OrderRecord, RedisData, Boolean, TimeWindow>() {
                    @Override
                    public void process(Boolean boolKey, Context ctx, Iterable<OrderRecord> elements, Collector<RedisData> out) throws Exception {
                        long windowEnd = ctx.window().getEnd();
                        long count = 0;
                        for (OrderRecord ignore : elements) count++;
                        String redisKey = "stat:minute_cnt:" + windowEnd;
                        out.collect(RedisData.ofString(redisKey, String.valueOf(count)));
                    }
                })
                .addSink(redisSink);

        // ========== 需求6 每个goodsType下品牌Top5 ==========
        SingleOutputStreamOperator<Tuple3<String, String, Integer>> typeBrandStream = distinctStream
                .flatMap(new FlatMapFunction<OrderRecord, Tuple3<String, String, Integer>>() {
                    @Override
                    public void flatMap(OrderRecord r, Collector<Tuple3<String, String, Integer>> out) throws Exception {
                        out.collect(Tuple3.of(r.getGoodsType(), r.getBrand(), r.getGoodsCount()));
                    }
                })
                .keyBy(new KeySelector<Tuple3<String, String, Integer>, Tuple2<String, String>>() {
                    @Override
                    public Tuple2<String, String> getKey(Tuple3<String, String, Integer> t) {
                        return Tuple2.of(t.f0, t.f1);
                    }
                })
                .reduce((t1, t2) -> Tuple3.of(t1.f0, t1.f1, t1.f2 + t2.f2));

        typeBrandStream
                .keyBy(new KeySelector<Tuple3<String, String, Integer>, String>() {
                    @Override
                    public String getKey(Tuple3<String, String, Integer> t) {
                        return t.f0;
                    }
                })
                .process(new ProcessFunction<Tuple3<String, String, Integer>, RedisData>() {
                    private transient MapState<String, Integer> brandSalesMap;

                    @Override
                    public void open(Configuration parameters) {
                        MapStateDescriptor<String, Integer> desc = new MapStateDescriptor<>("brandSalesMap", Types.STRING, Types.INT);
                        brandSalesMap = getRuntimeContext().getMapState(desc);
                    }

                    @Override
                    public void processElement(Tuple3<String, String, Integer> val, Context ctx, Collector<RedisData> out) throws Exception {
                        String brandName = val.f1;
                        int newSales = val.f2;
                        // 累加当前品类下品牌销量
                        int totalSales = brandSalesMap.contains(brandName) ? brandSalesMap.get(brandName) + newSales : newSales;
                        brandSalesMap.put(brandName, totalSales);

                        List<Tuple2<String, Integer>> allBrandSales = new ArrayList<>();
                        for (Map.Entry<String, Integer> entry : brandSalesMap.entries()) {
                            allBrandSales.add(Tuple2.of(entry.getKey(), entry.getValue()));
                        }
                        // 销量降序排序
                        allBrandSales.sort((a, b) -> Integer.compare(b.f1, a.f1));
                        // 严格截取前5，只遍历0~4，不会产生第6条写入
                        int realTop = Math.min(5, allBrandSales.size());
                        String redisKey = "stat:type_brand_top5:" + val.f0;
                        for (int i = 0; i < realTop; i++) {
                            Tuple2<String, Integer> item = allBrandSales.get(i);
                            out.collect(RedisData.ofZSet(redisKey, item.f0, item.f1));
                        }
                    }
                })
                .addSink(redisSink);


        env.execute("Flink Kafka多类型Redis输出任务");
    }

    // 通用排序工具：销量降序
    private static void allSortDesc(List<Tuple2<String, Integer>> list) {
        list.sort((a, b) -> Integer.compare(b.f1, a.f1));
    }
}