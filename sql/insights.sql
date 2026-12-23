-- Доли комментариев по темам — цифры для слайда «Что уже видно в комментариях».
-- Простая разметка по ключевым словам (предварительная, не машинное обучение).

WITH labeled AS (
    SELECT
        comment_id,
        CASE
            WHEN text ~* '(интернет|связ|тормоз|скорост|сеть|сигнал|whatsapp|тариф|гб|гиг)'
                THEN 'Связь и интернет'
            WHEN text ~* '(банк|bank|приложени|не работает|иштебей|перевод|карт)'
                THEN 'O!Bank и приложение'
            WHEN text ~* '(\?|как |когда|сколько|можно ли|где )'
                THEN 'Вопросы'
            WHEN text !~ '[[:alpha:]]'
                THEN 'Только эмодзи'
            ELSE 'Другое'
        END AS topic
    FROM staging.comments
)
SELECT
    topic                                              AS тема,
    count(*)                                           AS комментариев,
    round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS процент
FROM labeled
GROUP BY topic
ORDER BY комментариев DESC;