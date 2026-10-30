-- Idempotent registration only. Profile assignments require an explicit choice.
INSERT INTO permissoes (recurso, descricao)
SELECT 'relatorios.eficiencia_operacional', 'Relatório Eficiencia Operacional'
WHERE NOT EXISTS (SELECT 1 FROM permissoes WHERE recurso = 'relatorios.eficiencia_operacional');
UPDATE permissoes SET descricao = 'Relatório Eficiencia Operacional'
WHERE recurso = 'relatorios.eficiencia_operacional';
