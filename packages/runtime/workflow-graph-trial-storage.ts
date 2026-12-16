/** Online and fresh installs must create the same append-only authority. */
export function workflowGraphTrialDdl(schema: string) {
  return `CREATE TABLE IF NOT EXISTS ${schema}.workflow_graph_receipts (
    id uuid PRIMARY KEY, owner text NOT NULL, ontology text NOT NULL,
    receipt_digest text NOT NULL, receipt jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
  );
  CREATE OR REPLACE FUNCTION ${schema}.reject_graph_receipt_mutation()
  RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    RAISE EXCEPTION 'Workflow graph receipts are immutable';
  END $$;
  CREATE OR REPLACE TRIGGER graph_receipt_immutable
    BEFORE UPDATE OR DELETE ON ${schema}.workflow_graph_receipts
    FOR EACH ROW EXECUTE FUNCTION ${schema}.reject_graph_receipt_mutation();`;
}
