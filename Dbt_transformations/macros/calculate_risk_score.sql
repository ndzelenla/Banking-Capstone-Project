-- dbt/macros/calculate_risk_score.sql
{% macro calculate_risk_score(amount_usd, is_flagged_branch, fraud_score) %}
    CASE 
        WHEN {{ fraud_score }} > 80 THEN 100
        WHEN {{ amount_usd }} > 100000 THEN 90
        WHEN {{ amount_usd }} > 50000 THEN 70
        WHEN {{ is_flagged_branch }} = TRUE THEN 50
        WHEN {{ fraud_score }} > 50 THEN 40
        ELSE 10
    END
{% endmacro %}

-- dbt/macros/date_partition.sql
{% macro date_partition(column_name) %}
    CONCAT(
        YEAR({{ column_name }}), '/',
        LPAD(MONTH({{ column_name }}), 2, '0'), '/',
        LPAD(DAY({{ column_name }}), 2, '0')
    )
{% endmacro %}