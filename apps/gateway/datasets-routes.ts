import type express from 'express';
import type { Request } from 'express';
import { InvalidInput, requireScope, type Principal } from '../../packages/core/identity.js';
import { ontologyName } from '../../packages/ontology/schema.js';
import { Access } from '../../packages/runtime/access.js';
import type { Database } from '../../packages/runtime/database.js';
import { Datasets } from '../../packages/runtime/datasets.js';
import type { Metadata } from '../../packages/runtime/metadata.js';
import { organizationIdSchema } from '../../packages/runtime/organizations.js';

export interface DatasetRoutesDeps {
  db: Database;
  metadata: Metadata;
  defaultOntology: string;
  principal: (req: Request) => Principal;
  datasets?: Datasets;
}

function queryStringParam(req: Request, key: string): string | undefined {
  const val = req.query[key];
  return typeof val === 'string' && val.trim() ? val.trim() : undefined;
}

function queryIntParam(req: Request, key: string): number | undefined {
  const raw = queryStringParam(req, key);
  if (raw === undefined) return undefined;
  const num = Number(raw);
  return Number.isInteger(num) ? num : Number.NaN;
}

function stripRoutingFields(rawBody: unknown): {
  ontology?: string;
  organization?: string;
  payload: Record<string, unknown>;
} {
  if (!rawBody || typeof rawBody !== 'object' || Array.isArray(rawBody)) {
    return { payload: {} };
  }
  const copy: Record<string, unknown> = { ...(rawBody as Record<string, unknown>) };
  const rawOntology = copy._ontology ?? copy.ontology;
  const rawOrg = copy._organization ?? copy.organization;
  delete copy._ontology;
  delete copy.ontology;
  delete copy._organization;
  delete copy.organization;
  return {
    ontology: typeof rawOntology === 'string' && rawOntology.trim() ? rawOntology.trim() : undefined,
    organization: typeof rawOrg === 'string' && rawOrg.trim() ? rawOrg.trim() : undefined,
    payload: copy,
  };
}

/**
 * Mounts REST `/api/v2/datasets/*` routes with full scope, Owner/Org RLS, and CBAC enforcement.
 * Runs behind `LicenseGate.middleware()` which gates `/api/v2/datasets/*` under `pipelineBuilder`.
 */
export function mountDatasetRoutes(app: express.Express, deps: DatasetRoutesDeps): Datasets {
  const datasets = deps.datasets ?? new Datasets(deps.db);

  const resolveContext = async (req: Request, write: boolean, bodyMeta?: { ontology?: string; organization?: string }) => {
    const p = deps.principal(req);
    requireScope(p, write ? 'ontology:write' : 'ontology:read');
    const rawOnto = queryStringParam(req, 'ontology') ?? bodyMeta?.ontology ?? deps.defaultOntology;
    const targetOntology = ontologyName.parse(rawOnto);
    const rawOrg = queryStringParam(req, 'organization') ?? bodyMeta?.organization;
    const org = rawOrg !== undefined ? organizationIdSchema.parse(rawOrg) : undefined;
    const [loadedAccess, model] = await Promise.all([
      Access.load(deps.db, p, undefined, [targetOntology]),
      deps.metadata.active(targetOntology),
    ]);
    const access = org !== undefined ? loadedAccess.forOrganization(org) : loadedAccess;
    return { access, model };
  };

  app.post('/api/v2/datasets', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    res.status(201).json(await datasets.createDataset(access, model, payload));
  });

  app.get('/api/v2/datasets', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    res.json(await datasets.listDatasets(access, model));
  });

  app.get('/api/v2/datasets/:datasetId', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    res.json(await datasets.getDataset(access, model, String(req.params.datasetId)));
  });

  app.get('/api/v2/datasets/:datasetId/branches', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    res.json(await datasets.listBranches(access, model, String(req.params.datasetId)));
  });

  app.post('/api/v2/datasets/:datasetId/branches', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    res.status(201).json(
      await datasets.createBranch(access, model, { ...payload, datasetId: String(req.params.datasetId) }),
    );
  });

  app.post('/api/v2/datasets/:datasetId/branches/merge', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    res.json(
      await datasets.mergeBranch(access, model, { ...payload, datasetId: String(req.params.datasetId) }),
    );
  });

  app.get('/api/v2/datasets/:datasetId/transactions', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const branch = queryStringParam(req, 'branch');
    const limit = queryIntParam(req, 'limit');
    res.json(
      await datasets.listTransactions(access, model, {
        datasetId: String(req.params.datasetId),
        ...(branch !== undefined ? { branch } : {}),
        ...(limit !== undefined ? { limit } : {}),
      }),
    );
  });

  app.post('/api/v2/datasets/:datasetId/transactions', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    const commitFlag = payload.commit;
    delete payload.commit;
    if (commitFlag !== undefined && typeof commitFlag !== 'boolean') {
      throw new InvalidInput('Field "commit" must be a boolean when provided');
    }
    const datasetId = String(req.params.datasetId);
    if (commitFlag === false) {
      res.status(201).json(await datasets.openTransaction(access, model, { ...payload, datasetId }));
      return;
    }
    res.status(201).json(await datasets.commitTransaction(access, model, { ...payload, datasetId }));
  });

  app.post('/api/v2/datasets/:datasetId/transactions/:transactionId/commit', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    res.json(
      await datasets.commitTransaction(access, model, {
        ...payload,
        datasetId: String(req.params.datasetId),
        transactionId: String(req.params.transactionId),
      }),
    );
  });

  app.post('/api/v2/datasets/:datasetId/transactions/:transactionId/abort', async (req, res) => {
    const { ontology, organization } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    const datasetId = String(req.params.datasetId);
    const transactionId = String(req.params.transactionId);
    res.json(await datasets.abortTransaction(access, model, { datasetId, transactionId }));
  });

  app.get('/api/v2/datasets/:datasetId/branches/:branch/view', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const limit = queryIntParam(req, 'limit');
    const offset = queryIntParam(req, 'offset');
    const asOfTransactionId = queryStringParam(req, 'asOfTransactionId');
    res.json(
      await datasets.readBranchView(access, model, {
        datasetId: String(req.params.datasetId),
        branch: String(req.params.branch),
        ...(limit !== undefined ? { limit } : {}),
        ...(offset !== undefined ? { offset } : {}),
        ...(asOfTransactionId !== undefined ? { asOfTransactionId } : {}),
      }),
    );
  });

  app.get('/api/v2/datasets/:datasetId/branches/:branch/preview', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const limit = queryIntParam(req, 'limit');
    const offset = queryIntParam(req, 'offset');
    res.json(
      await datasets.previewRows(access, model, {
        datasetId: String(req.params.datasetId),
        branch: String(req.params.branch),
        ...(limit !== undefined ? { limit } : {}),
        ...(offset !== undefined ? { offset } : {}),
      }),
    );
  });

  app.get('/api/v2/datasets/:datasetId/schema-diff', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const fromTransactionId = queryStringParam(req, 'fromTransactionId');
    const toTransactionId = queryStringParam(req, 'toTransactionId');
    const fromBranch = queryStringParam(req, 'fromBranch');
    const toBranch = queryStringParam(req, 'toBranch');
    res.json(
      await datasets.diffSchemas(access, model, {
        datasetId: String(req.params.datasetId),
        ...(fromTransactionId !== undefined ? { fromTransactionId } : {}),
        ...(toTransactionId !== undefined ? { toTransactionId } : {}),
        ...(fromBranch !== undefined ? { fromBranch } : {}),
        ...(toBranch !== undefined ? { toBranch } : {}),
      }),
    );
  });

  return datasets;
}
