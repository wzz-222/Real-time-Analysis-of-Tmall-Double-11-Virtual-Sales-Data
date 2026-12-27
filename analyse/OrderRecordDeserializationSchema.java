package org.example.deserialization;

import com.alibaba.fastjson.JSON;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.entity.OrderRecord;

import java.io.IOException;

public class OrderRecordDeserializationSchema implements KafkaRecordDeserializationSchema<OrderRecord> {
    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<OrderRecord> out) throws IOException {
        String json = new String(record.value());
        OrderRecord order = JSON.parseObject(json, OrderRecord.class);
        order.setEventTime(System.currentTimeMillis());
        out.collect(order);
    }

    @Override
    public TypeInformation<OrderRecord> getProducedType() {
        return Types.POJO(OrderRecord.class);
    }
}