DELETE FROM public.rotations
WHERE id IN
(SELECT id
    FROM
        (SELECT id,
         ROW_NUMBER() OVER( PARTITION BY g."GAME_ID",
         g."PLAYER_ID"
        ORDER BY  id ) AS row_num
        FROM public.rotations as g ) t
        WHERE t.row_num > 1);