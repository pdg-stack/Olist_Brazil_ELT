{#-
    Generic test: column_not_before(model, column_name, earlier_column)

    Fails for every row where `column_name` is EARLIER than `earlier_column`,
    which is an impossible order of events (e.g. delivered before purchased).
    Rows where either value is NULL are ignored, since a missing date is not a
    wrong date.

    Usage in a schema file:
      - name: order_approved_at
        data_tests:
          - column_not_before:
              arguments:
                earlier_column: order_purchase_timestamp
-#}
{% test column_not_before(model, column_name, earlier_column) %}
    select *
    from {{ model }}
    where {{ column_name }} is not null
      and {{ earlier_column }} is not null
      and {{ column_name }} < {{ earlier_column }}
{% endtest %}
