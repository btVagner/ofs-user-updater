DELETE pp FROM perfil_permissao pp JOIN permissoes pm ON pm.id = pp.permissao_id
WHERE pm.recurso = 'relatorios.eficiencia_operacional';
DELETE FROM permissoes WHERE recurso = 'relatorios.eficiencia_operacional';
