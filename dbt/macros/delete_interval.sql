{% macro delete_current_interval() %}
    {% if is_incremental() %}
        delete from {{ this }}
        where year between {{ var('start_year') }} and {{ var('end_year') }}
    {% else %}
        select 1
    {% endif %}
{% endmacro %}
