{# A value an analyst may see: stars, plus the last `keep_last` characters. Nulls stay null. #}
{% macro apply_pii_mask(column, keep_last=0, mask_char='*') -%}
    case
        when {{ column }} is not null
            then repeat('{{ mask_char }}', 4)
            {%- if keep_last > 0 %} || right({{ column }}, {{ keep_last }}) {%- endif %}
    end
{%- endmacro %}
