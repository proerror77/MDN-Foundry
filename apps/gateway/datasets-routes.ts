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
  confirmReadAccess?: (access: Access) => Promise<void>;
  authorizeMemberRequest?: (req: Request) => Promise<void>;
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
    if (deps.authorizeMemberRequest) {
      await deps.authorizeMemberRequest(req);
    }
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

  const finishRead = async (req: Request, access: Access) => {
    if (deps.confirmReadAccess) {
      await deps.confirmReadAccess(access);
    }
    if (deps.authorizeMemberRequest) {
      await deps.authorizeMemberRequest(req);
    }
  };

  const finishWrite = async (req: Request) => {
    if (deps.authorizeMemberRequest) {
      await deps.authorizeMemberRequest(req);
    }
  };

  app.post('/api/v2/datasets', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    const created = await datasets.createDataset(access, model, payload);
    await finishWrite(req);
    res.status(201).json(created);
  });

  app.get('/api/v2/datasets', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const result = await datasets.listDatasets(access, model);
    await finishRead(req, access);
    res.json(result);
  });

  app.get('/api/v2/datasets/:datasetId', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const result = await datasets.getDataset(access, model, String(req.params.datasetId));
    await finishRead(req, access);
    res.json(result);
  });

  app.get('/api/v2/datasets/:datasetId/branches', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const result = await datasets.listBranches(access, model, String(req.params.datasetId));
    await finishRead(req, access);
    res.json(result);
  });

  app.post('/api/v2/datasets/:datasetId/branches', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    const result = await datasets.createBranch(access, model, { ...payload, datasetId: String(req.params.datasetId) });
    await finishWrite(req);
    res.status(201).json(result);
  });

  app.post('/api/v2/datasets/:datasetId/branches/merge', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    const result = await datasets.mergeBranch(access, model, { ...payload, datasetId: String(req.params.datasetId) });
    await finishWrite(req);
    res.json(result);
  });

  app.get('/api/v2/datasets/:datasetId/transactions', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const branch = queryStringParam(req, 'branch');
    const limit = queryIntParam(req, 'limit');
    const result = await datasets.listTransactions(access, model, {
      datasetId: String(req.params.datasetId),
      ...(branch !== undefined ? { branch } : {}),
      ...(limit !== undefined ? { limit } : {}),
    });
    await finishRead(req, access);
    res.json(result);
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
    const result = commitFlag === false
      ? await datasets.openTransaction(access, model, { ...payload, datasetId })
      : await datasets.commitTransaction(access, model, { ...payload, datasetId });
    await finishWrite(req);
    res.status(201).json(result);
  });

  app.post('/api/v2/datasets/:datasetId/transactions/:transactionId/commit', async (req, res) => {
    const { ontology, organization, payload } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    const result = await datasets.commitTransaction(access, model, {
      ...payload,
      datasetId: String(req.params.datasetId),
      transactionId: String(req.params.transactionId),
    });
    await finishWrite(req);
    res.json(result);
  });

  app.post('/api/v2/datasets/:datasetId/transactions/:transactionId/abort', async (req, res) => {
    const { ontology, organization } = stripRoutingFields(req.body);
    const { access, model } = await resolveContext(req, true, { ontology, organization });
    const datasetId = String(req.params.datasetId);
    const transactionId = String(req.params.transactionId);
    const result = await datasets.abortTransaction(access, model, { datasetId, transactionId });
    await finishWrite(req);
    res.json(result);
  });

  app.get('/api/v2/datasets/:datasetId/branches/:branch/view', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const limit = queryIntParam(req, 'limit');
    const offset = queryIntParam(req, 'offset');
    const asOfTransactionId = queryStringParam(req, 'asOfTransactionId');
    const result = await datasets.readBranchView(access, model, {
      datasetId: String(req.params.datasetId),
      branch: String(req.params.branch),
      ...(limit !== undefined ? { limit } : {}),
      ...(offset !== undefined ? { offset } : {}),
      ...(asOfTransactionId !== undefined ? { asOfTransactionId } : {}),
    });
    await finishRead(req, access);
    res.json(result);
  });

  app.get('/api/v2/datasets/:datasetId/branches/:branch/preview', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const limit = queryIntParam(req, 'limit');
    const offset = queryIntParam(req, 'offset');
    const result = await datasets.previewRows(access, model, {
      datasetId: String(req.params.datasetId),
      branch: String(req.params.branch),
      ...(limit !== undefined ? { limit } : {}),
      ...(offset !== undefined ? { offset } : {}),
    });
    await finishRead(req, access);
    res.json(result);
  });

  app.get('/api/v2/datasets/:datasetId/schema-diff', async (req, res) => {
    const { access, model } = await resolveContext(req, false);
    const fromTransactionId = queryStringParam(req, 'fromTransactionId');
    const toTransactionId = queryStringParam(req, 'toTransactionId');
    const fromBranch = queryStringParam(req, 'fromBranch');
    const toBranch = queryStringParam(req, 'toBranch');
    const result = await datasets.diffSchemas(access, model, {
      datasetId: String(req.params.datasetId),
      ...(fromTransactionId !== undefined ? { fromTransactionId } : {}),
      ...(toTransactionId !== undefined ? { toTransactionId } : {}),
      ...(fromBranch !== undefined ? { fromBranch } : {}),
      ...(toBranch !== undefined ? { toBranch } : {}),
    });
    await finishRead(req, access);
    res.json(result);
  });

  return datasets;
}
