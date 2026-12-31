{% test positive_value(model, column_name, allow_zero=true) %}
select *
from {{ model }}
where {{ column_name }} is not null
  and (
      {% if allow_zero %}
          {{ column_name }} < 0
      {% else %}
          {{ column_name }} <= 0
      {% endif %}
  )
{% endtest %}

