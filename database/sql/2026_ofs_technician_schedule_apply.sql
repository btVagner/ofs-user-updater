CREATE TABLE IF NOT EXISTS ofs_technician_schedule_snapshot (
    root_resource_id VARCHAR(64) NOT NULL,
    week_start DATE NOT NULL,
    payload_json LONGTEXT NOT NULL,
    published_at DATETIME(6) NOT NULL,
    PRIMARY KEY (root_resource_id, week_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ofs_technician_schedule_month_snapshot (
    root_resource_id VARCHAR(64) NOT NULL,
    month_start DATE NOT NULL,
    payload_json LONGTEXT NOT NULL,
    published_at DATETIME(6) NOT NULL,
    PRIMARY KEY (root_resource_id, month_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ofs_technician_schedule_control (
    id TINYINT UNSIGNED NOT NULL PRIMARY KEY,
    last_manual_started_at DATETIME(6) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO ofs_technician_schedule_control (id) VALUES (1)
ON DUPLICATE KEY UPDATE id = 1;

INSERT INTO permissoes (recurso, descricao)
SELECT 'ofs.escala_tecnicos.visualizar', 'Visualizar escala dos técnicos'
WHERE NOT EXISTS (
    SELECT 1 FROM permissoes WHERE recurso = 'ofs.escala_tecnicos.visualizar'
);
