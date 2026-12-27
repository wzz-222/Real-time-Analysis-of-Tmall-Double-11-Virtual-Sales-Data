package org.example.sink;

public class RedisData {
    // redis存储类型 string/zset/hash
    private String type;
    // redis主key
    private String redisKey;
    // string值 / zset member / hash field
    private String val1;
    // zset score / hash value
    private String val2;

    public RedisData(){}

    // String类型构建
    public static RedisData ofString(String redisKey, String val1){
        RedisData data = new RedisData();
        data.type = "string";
        data.redisKey = redisKey;
        data.val1 = val1;
        return data;
    }

    // ZSet类型构建
    public static RedisData ofZSet(String redisKey, String member, double score){
        RedisData data = new RedisData();
        data.type = "zset";
        data.redisKey = redisKey;
        data.val1 = member;
        data.val2 = String.valueOf(score);
        return data;
    }

    // Hash类型构建
    public static RedisData ofHash(String redisKey, String field, String value){
        RedisData data = new RedisData();
        data.type = "hash";
        data.redisKey = redisKey;
        data.val1 = field;
        data.val2 = value;
        return data;
    }

    // getter setter
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    public String getRedisKey() { return redisKey; }
    public void setRedisKey(String redisKey) { this.redisKey = redisKey; }
    public String getVal1() { return val1; }
    public void setVal1(String val1) { this.val1 = val1; }
    public String getVal2() { return val2; }
    public void setVal2(String val2) { this.val2 = val2; }
}