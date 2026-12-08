select *
from
    {{ fonte_lake('ts_empreendimentos_sem_indicacao_de_demanda_2026_09_02', 'trabalho_social_lake') }}
