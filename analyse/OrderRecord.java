package org.example.entity;

public class OrderRecord {
    private String brand;
    private Integer goodsCount;
    private String goodsName;
    private String goodsNo;
    private Integer goodsPrice;
    private String goodsType;
    private String orderNo;
    private String orderSize;
    private Long totalPrice;
    private Long eventTime;

    public OrderRecord() {}

    public String getBrand() { return brand; }
    public void setBrand(String brand) { this.brand = brand; }
    public Integer getGoodsCount() { return goodsCount; }
    public void setGoodsCount(Integer goodsCount) { this.goodsCount = goodsCount; }
    public String getGoodsName() { return goodsName; }
    public void setGoodsName(String goodsName) { this.goodsName = goodsName; }
    public String getGoodsNo() { return goodsNo; }
    public void setGoodsNo(String goodsNo) { this.goodsNo = goodsNo; }
    public Integer getGoodsPrice() { return goodsPrice; }
    public void setGoodsPrice(Integer goodsPrice) { this.goodsPrice = goodsPrice; }
    public String getGoodsType() { return goodsType; }
    public void setGoodsType(String goodsType) { this.goodsType = goodsType; }
    public String getOrderNo() { return orderNo; }
    public void setOrderNo(String orderNo) { this.orderNo = orderNo; }
    public String getOrderSize() { return orderSize; }
    public void setOrderSize(String orderSize) { this.orderSize = orderSize; }
    public Long getTotalPrice() { return totalPrice; }
    public void setTotalPrice(Long totalPrice) { this.totalPrice = totalPrice; }
    public Long getEventTime() { return eventTime; }
    public void setEventTime(Long eventTime) { this.eventTime = eventTime; }

    @Override
    public String toString() {
        return "OrderRecord{" +
                "brand='" + brand + '\'' +
                ", goodsCount=" + goodsCount +
                ", goodsName='" + goodsName + '\'' +
                ", goodsNo='" + goodsNo + '\'' +
                ", goodsPrice=" + goodsPrice +
                ", goodsType='" + goodsType + '\'' +
                ", orderNo='" + orderNo + '\'' +
                ", orderSize='" + orderSize + '\'' +
                ", totalPrice=" + totalPrice +
                ", eventTime=" + eventTime +
                '}';
    }
}