# store_hse

## Модель данных

### ER-диаграмма звезды

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_id"
    dim_dates ||--o{ fct_orders : "order_date"
    fct_orders ||--|{ fct_order_items : "order_id"
    dim_products ||--o{ fct_order_items : "product_id"
    dim_customers ||--o{ fct_order_items : "customer_id"
    dim_dates ||--o{ fct_order_items : "order_date"

    fct_orders {
        int order_id PK
        int customer_id FK
        date order_date FK
        text order_status
        numeric order_amount
        int items_count
        numeric paid_amount
        numeric refunded_amount
        numeric net_paid_amount
        bool is_confirmed
    }
    fct_order_items {
        text order_item_id PK
        int order_id FK
        int product_id FK
        int customer_id FK
        date order_date FK
        int quantity
        numeric unit_price
        numeric discount_amount
        numeric line_amount
        bool is_confirmed
    }
    dim_customers {
        int customer_id PK
        text city
        text acquisition_channel
        int first_confirmed_order_id
        timestamp first_confirmed_at
        int confirmed_orders_count
        numeric confirmed_revenue
        bool is_buyer
    }
    dim_products {
        int product_id PK
        text product_name
        text brand
        text category_name
        text parent_category_name
        text root_category_name
    }
    dim_dates {
        date date_day PK
        int year
        int quarter
        int month
        int day_of_week
        bool is_weekend
    }
```

### Витрины

- fct_orders — одна строка: заказ; отвечает на вопросы о выручке по месяцам и среднем чеке по городам.
- fct_order_items — одна строка: товар в заказе; отвечает на вопросы о выручке по категориям товаров и о том, какие бренды чаще возвращают.
- dim_customers — одна строка: клиент, включая не купивших; отвечает на вопрос о доле покупателей по каналам привлечения.
- dim_products — одна строка: товар; даёт срезы по бренду и иерархии категорий.
- dim_dates — одна строка: день; даёт группировку по году, кварталу, месяцу и дню недели.

### Хранение в Greenplum

| Витрина | Распределение | Почему |
|---|---|---|
| fct_orders | distributed by (order_id) | Ключ уникальный, строки распределяются равномерно. raw.orders, raw.order_items, raw.payments и fct_order_items тоже распределены по order_id, поэтому соединение по order_id идёт без пересылки строк между сегментами. |
| fct_order_items | distributed by (order_id), orientation = column | Позиции лежат на том же сегменте, что и их заказ. Если бы ключи у fct_order_items и fct_orders были разными, при соединении одну из таблиц пришлось бы перераспределять по сети. Колоночное хранение подходит, потому что отчёты читают несколько столбцов из широкой таблицы. |
| dim_customers | distributed replicated | Маленькое измерение (40 строк): копия на каждом сегменте, соединение с фактами без пересылки строк. |
| dim_products | distributed replicated | Маленькое измерение (13 строк). |
| dim_dates | distributed replicated | Маленькое измерение (133 строки). |

### Граф lineage

![lineage](docs/lineage.png)

## Инкрементальная модель fct_order_items

fct_order_items сделана incremental-моделью (unique_key = order_item_id). При обычном запуске она добавляет только позиции заказов, у которых ordered_at больше максимального ordered_at в таблице.

Что такая модель пропустит:

- изменение статуса старого заказа (оплата, возврат, отмена после даты заказа);
- изменение позиций старого заказа (количество, цена, скидка, новый товар);
- удаление заказа или позиции в источнике;
- заказы, которые попали в источник позже, но с ordered_at меньше текущего максимума;
- заказы с тем же ordered_at, что и последний загруженный (условие строгое).
