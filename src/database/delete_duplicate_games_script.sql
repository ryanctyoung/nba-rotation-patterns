DELETE FROM public.games
WHERE id IN
(SELECT id
    FROM
        (SELECT id,
         ROW_NUMBER() OVER( PARTITION BY g."GAME_ID",
         g."TEAM_ID"
        ORDER BY  id ) AS row_num
        FROM public.games as g ) t
        WHERE t.row_num > 1);