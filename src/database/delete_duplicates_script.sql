DELETE FROM public.[TABLE]
WHERE id IN
(SELECT id
    FROM
        (SELECT id,
         ROW_NUMBER() OVER( PARTITION BY [CONSTRAINTFIELDS]
        ORDER BY  id ) AS row_num
        FROM public.[TABLE] as g ) t
        WHERE t.row_num > 1);