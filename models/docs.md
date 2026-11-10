{% docs __overview__ %}
# Аналитический слой интернет-магазина

Сервис loader копирует таблицы OLTP-базы магазина в Greenplum (база dwh, схема raw).
dbt строит из них три слоя:

- staging (analytics_staging) — по одной модели на таблицу источника;
- intermediate (analytics_intermediate) — соединения и агрегации;
- marts (analytics_marts) — витрины по схеме «звезда»: fct_orders, fct_order_items, dim_customers, dim_products, dim_dates.

Найденная проблема: у заказа 113 два успешных списания по 200 при сумме заказа 200.
Тест assert_confirmed_orders_not_overcharged выдаёт предупреждение (warn).
{% enddocs %}

{% docs confirmed_order %}
Подтверждённая покупка — заказ со статусом paid и хотя бы одной успешной оплатой.
Возврат (успешная операция с отрицательной суммой) оплатой не считается.
{% enddocs %}
