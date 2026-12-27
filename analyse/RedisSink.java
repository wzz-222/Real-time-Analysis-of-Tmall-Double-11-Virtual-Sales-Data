package org.example.sink;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

public class RedisSink extends RichSinkFunction<RedisData> {
    private static final long serialVersionUID = 1L;
    private final String host;
    private final int port;
    private String password;
    private JedisPool jedisPool;
    private Jedis jedis;

    public RedisSink(String host, int port, String rawPwd) {
        this.host = host;
        this.port = port;
        if(rawPwd == null || rawPwd.trim().isEmpty()){
            this.password = null;
        }else{
            this.password = rawPwd.trim();
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        RuntimeContext ctx = getRuntimeContext();
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(20);
        poolConfig.setMaxIdle(8);
        poolConfig.setMinIdle(2);
        if(this.password != null){
            jedisPool = new JedisPool(poolConfig, host, port, 3000, password);
        }else{
            jedisPool = new JedisPool(poolConfig, host, port, 3000);
        }
        jedis = jedisPool.getResource();
        System.out.println("==== Redis连接成功 PING:" + jedis.ping());
    }

    @Override
    public void invoke(RedisData data, Context context) throws Exception {
        System.out.println("【Redis写入】类型:"+data.getType()+" | Key:"+data.getRedisKey()+" | val1:"+data.getVal1()+" | val2:"+data.getVal2());
        switch (data.getType()){
            case "string":
                jedis.set(data.getRedisKey(), data.getVal1());
                break;
            case "zset":
                // 只更新member分数，不再删除整个集合
                double score = Double.parseDouble(data.getVal2());
                jedis.zadd(data.getRedisKey(), score, data.getVal1());
                // 区分榜单裁剪：top5 / top5
                if(data.getRedisKey().equals("stat:goods_type_top5")){
                    // 保留前10，下标0~9，删除5及以后
                    jedis.zremrangeByRank(data.getRedisKey(), 5, -1);
                }else if(data.getRedisKey().startsWith("stat:type_brand_top5")
                        || data.getRedisKey().startsWith("stat:brand_type_top5")){
                    // 分组Top5，保留前5
                    jedis.zremrangeByRank(data.getRedisKey(), 5, -1);
                }
                break;
            case "hash":
                jedis.hset(data.getRedisKey(), data.getVal1(), data.getVal2());
                break;
        }
    }

    @Override
    public void close() throws Exception {
        if(jedis != null) jedis.close();
        if(jedisPool != null) jedisPool.close();
        super.close();
    }
}