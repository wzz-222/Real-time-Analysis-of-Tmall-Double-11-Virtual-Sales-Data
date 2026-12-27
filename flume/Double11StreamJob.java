package com.realtime;

import com.alibaba.fastjson.JSON;
import com.realtime.entity.OrderDetail;
import com.realtime.entity.OrderMain;
import com.realtime.entity.OrderResultDTO;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class Double11StreamJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 消费原始订单kafka
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("192.168.121.100:9092")
                .setTopics("raw_order")
                .setGroupId("double11-clean-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> rawStream = env.fromSource(kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "RawOrderSource");

        // 清洗拆分数组
        DataStream<OrderResultDTO> cleanStream = rawStream.flatMap(new CleanFunc());

        // 方案：先转字符串，再输出kafka，彻底解决泛型/方法不存在报错
        DataStream<String> finalJsonStream = cleanStream.map(dto -> JSON.toJSONString(dto));

        // Kafka Sink 字符串版本，API无报错
        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
                .setBootstrapServers("192.168.121.100:9092")
                .setRecordSerializer(
                        org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema.builder()
                                .setTopic("order_result")
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .build();
        finalJsonStream.sinkTo(kafkaSink);

        env.execute("双十一订单实时清洗任务");
    }

    public static class CleanFunc implements FlatMapFunction<String, OrderResultDTO> {
        @Override
        public void flatMap(String json, Collector<OrderResultDTO> out) throws Exception {
            try {
                // 解析订单实体
                OrderMain order = JSON.parseObject(json, OrderMain.class);
                Integer totalPrice = order.getTotalPrice();
                String orderNo = order.getOrderNo();

                // 过滤脏订单
                if (totalPrice == null || totalPrice <= 0) return;

                // 判断订单档位
                String orderSize;
                if (totalPrice < 1000) {
                    orderSize = "小额订单";
                } else if (totalPrice < 10000) {
                    orderSize = "中额订单";
                } else {
                    orderSize = "大额订单";
                }

                // 遍历商品数组拆分
                for (OrderDetail detail : order.getDetal()) {
                    String goodsName = detail.getGoodsName();
                    if (goodsName == null || goodsName.trim().isEmpty()) continue;

                    String brand = goodsName.split(" ")[0];

                    OrderResultDTO dto = new OrderResultDTO();
                    dto.setOrderNo(orderNo);
                    dto.setTotalPrice(totalPrice);
                    dto.setGoodsNo(detail.getGoodsNo());
                    dto.setGoodsCount(detail.getGoodsCount());
                    dto.setGoodsPrice(detail.getGoodsPrice());
                    dto.setGoodsName(goodsName);
                    dto.setGoodsType(detail.getGoodsType());
                    dto.setOrderSize(orderSize);
                    dto.setBrand(brand);

                    out.collect(dto);
                }
            } catch (Exception e) {
                // 丢弃解析失败脏数据
                return;
            }
        }
    }
}