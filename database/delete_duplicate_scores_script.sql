DELETE FROM public.score_histories
WHERE id IN
(SELECT id
    FROM
        (SELECT id,
         ROW_NUMBER() OVER( PARTITION BY g."gameId",
         g."personId", g."gameTime"
        ORDER BY  id ) AS row_num
        FROM public.score_histories as g ) t
        WHERE t.row_num > 1);