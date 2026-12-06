{#- Every key in an SCD2 dimension must have exactly one current version. -#}
{% test one_current_version_per_key(model, key) %}
select {{ key }}, count(*) as current_versions
from {{ model }}
where is_current
group by {{ key }}
having count(*) <> 1
{% endtest %}
