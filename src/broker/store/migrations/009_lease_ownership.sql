ALTER TABLE deliveries
ADD COLUMN lease_owner_application TEXT CHECK (
    lease_owner_application IS NULL
    OR (
        state = 'leased'
        AND length(CAST(lease_owner_application AS BLOB)) BETWEEN 1 AND 64
        AND instr(lease_owner_application, char(0)) = 0
        AND lease_owner_application GLOB '[a-z]*'
        AND lease_owner_application NOT GLOB '*[^a-z0-9_.-]*'
        AND lease_owner_application NOT LIKE '%..%'
        AND substr(lease_owner_application, -1) <> '.'
    )
);
