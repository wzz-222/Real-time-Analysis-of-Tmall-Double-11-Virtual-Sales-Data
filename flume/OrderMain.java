package com.realtime.entity;
import java.util.List;

public class OrderMain {
    private String orderNo;
    private Integer totalPrice;
    private List<OrderDetail> detal;

    public String getOrderNo() {
        return orderNo;
    }
    public void setOrderNo(String orderNo) {
        this.orderNo = orderNo;
    }
    public Integer getTotalPrice() {
        return totalPrice;
    }
    public void setTotalPrice(Integer totalPrice) {
        this.totalPrice = totalPrice;
    }
    public List<OrderDetail> getDetal() {
        return detal;
    }
    public void setDetal(List<OrderDetail> detal) {
        this.detal = detal;
    }
}