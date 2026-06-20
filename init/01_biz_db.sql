-- =============================================
-- 电商业务数据库初始化脚本 (MySQL侧)
-- 目标：模拟真实电商简易数仓源数据
-- =============================================
CREATE DATABASE IF NOT EXISTS biz_db;
USE biz_db;

-- 1. 用户表
CREATE TABLE `dim_user` (
  `user_id` BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '用户ID',
  `user_name` VARCHAR(64) NOT NULL COMMENT '用户昵称',
  `city` VARCHAR(32) COMMENT '所在城市',
  `user_level` TINYINT DEFAULT 1 COMMENT '会员等级: 1普通, 2银牌, 3金牌',
  `register_date` DATE COMMENT '注册日期',
  `create_time` DATETIME DEFAULT CURRENT_TIMESTAMP
) COMMENT '用户维度表';

-- 2. 商品表 (带分类)
CREATE TABLE `dim_product` (
  `product_id` BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '商品ID',
  `product_name` VARCHAR(128) NOT NULL COMMENT '商品名称',
  `category` VARCHAR(32) COMMENT '一级分类',
  `sub_category` VARCHAR(32) COMMENT '二级分类',
  `brand` VARCHAR(32) COMMENT '品牌',
  `price` DECIMAL(10,2) COMMENT '商品单价',
  `create_time` DATETIME DEFAULT CURRENT_TIMESTAMP
) COMMENT '商品维度表';

-- 3. 订单事实表 (核心，用于展示CDC实时同步)
CREATE TABLE `fact_order` (
  `order_id` BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '订单ID',
  `order_no` VARCHAR(32) NOT NULL COMMENT '订单编号',
  `user_id` BIGINT NOT NULL COMMENT '用户ID（外键）',
  `product_id` BIGINT NOT NULL COMMENT '商品ID（外键）',
  `order_amount` DECIMAL(18,2) COMMENT '订单总金额（实付）',
  `order_quantity` INT DEFAULT 1 COMMENT '购买数量',
  `order_status` TINYINT DEFAULT 0 COMMENT '订单状态: 0待付款, 1已支付, 2已发货, 3已完成, 4已取消',
  `pay_type` TINYINT DEFAULT 0 COMMENT '支付方式: 0微信, 1支付宝, 2银行卡',
  `order_date` DATE NOT NULL COMMENT '下单日期（分区键）',
  `create_time` DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  `update_time` DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间（Flink CDC监控字段）'
) COMMENT '订单事实表（增量表）';

-- 4. 区域字典表 (小维表，用于测试维表JOIN)
CREATE TABLE `dim_region` (
  `region_code` VARCHAR(8) PRIMARY KEY COMMENT '区域编码',
  `region_name` VARCHAR(16) COMMENT '区域名称',
  `manager` VARCHAR(16) COMMENT '区域负责人'
);

-- =============================================
-- 插入基础样例数据 (模拟业务写入)
-- =============================================

INSERT INTO dim_user (user_id, user_name, city, user_level, register_date) VALUES
(1, '张三', '上海市', 3, '2024-01-15'),
(2, '李四', '北京市', 2, '2024-03-20'),
(3, '王五', '深圳市', 1, '2024-06-01'),
(4, '赵六', '杭州市', 2, '2024-07-11'),
(5, '孙七', '成都市', 1, '2024-08-05');

INSERT INTO dim_product (product_id, product_name, category, sub_category, brand, price) VALUES
(101, 'iPhone 15 Pro', '数码电器', '手机', 'Apple', 7999.00),
(102, '联想拯救者Y9000P', '数码电器', '笔记本', 'Lenovo', 9499.00),
(103, '蒙牛特仑苏牛奶', '食品生鲜', '乳品', '蒙牛', 65.00),
(104, '格力1.5匹空调', '家居生活', '大家电', 'Gree', 2999.00),
(105, '耐克飞马跑鞋', '运动户外', '运动鞋', 'Nike', 899.00);

INSERT INTO dim_region (region_code, region_name, manager) VALUES
('EC', '华东大区', '张总'),
('NC', '华北大区', '李总'),
('SC', '华南大区', '王总');

-- 模拟插入5笔7月份的订单 (全量历史)
INSERT INTO fact_order (order_no, user_id, product_id, order_amount, order_quantity, order_status, pay_type, order_date) VALUES
('ORD2024070101', 1, 101, 7999.00, 1, 3, 1, '2024-07-01'),
('ORD2024070202', 2, 103, 130.00, 2, 3, 0, '2024-07-02'),
('ORD2024070303', 3, 104, 5998.00, 2, 2, 1, '2024-07-03'),
('ORD2024070404', 1, 105, 899.00, 1, 1, 1, '2024-07-04'),
('ORD2024070505', 4, 102, 9499.00, 1, 3, 0, '2024-07-05');

-- 模拟插入8月份的一笔新增订单 (用于增量同步演示)
INSERT INTO fact_order (order_no, user_id, product_id, order_amount, order_quantity, order_status, pay_type, order_date) VALUES
('ORD2024080101', 5, 104, 2999.00, 1, 1, 1, '2024-08-01');