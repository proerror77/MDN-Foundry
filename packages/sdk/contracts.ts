import type { ObjectData, ObjectRef } from '../ontology/schema.js';

type Scalar = string | number | boolean | null;
export interface Query {
  type: string;
  where?: Record<string, Scalar>;
  filter?: unknown;
  orderBy?: { property: string; direction?: 'asc' | 'desc' }[];
  intervalOverlap?: { start: string; end: string; from: string; until: string; includeUnknown?: boolean };
  select?: string[];
  limit?: number;
  cursor?: string;
  from?: { object: ObjectRef; link: string; as?: string };
}

export type SetQueryWire = Omit<Query, 'limit' | 'cursor' | 'select'>;
export type SetTraverseStepWire = { link: string; as?: string };
export type SetExpressionWire =
  | { op: 'query'; query: SetQueryWire }
  | { op: 'refs'; objects: ObjectRef[] }
  | { op: 'union' | 'intersection'; sets: SetExpressionWire[] }
  | { op: 'difference'; left: SetExpressionWire; right: SetExpressionWire }
  | { op: 'traverse'; set: SetExpressionWire; frontierLimit?: number; path: SetTraverseStepWire[] }
  | { op: 'saved'; id: string }
  | { op: 'machinery'; analysis: Record<string, unknown> }
  | {
      op: 'sharedProperty';
      sharedProperty: string;
      where?: Record<string, Scalar>;
      filter?: unknown;
      orderBy?: { property: string; direction?: 'asc' | 'desc' }[];
      types?: string[];
    };

export type SetMetricSpec<Prop extends string = string> =
  | { op: 'count'; property?: Prop }
  | { op: 'sum' | 'min' | 'max' | 'avg'; property: Prop };

export interface EvaluateSetInput {
  set: SetExpressionWire;
  view?: string;
  limit?: number;
  cursor?: string;
  scenarioId?: string;
}

export interface EvaluateSetResult<T = ObjectData> {
  items: T[];
  total: number;
  cursor?: string;
}

export interface AggregateSetInput<
  Prop extends string = string,
  M extends Record<string, SetMetricSpec<Prop>> = Record<string, SetMetricSpec<Prop>>,
> {
  set: SetExpressionWire;
  view?: string;
  groupBy?: Prop[];
  metrics: M;
  scenarioId?: string;
}

export interface AggregateSetBucket<M extends Record<string, unknown> = Record<string, SetMetricSpec>> {
  group: Record<string, unknown>;
  metrics: { [K in keyof M]: number | null };
}

export interface AggregateSetResult<M extends Record<string, unknown> = Record<string, SetMetricSpec>> {
  count: number;
  items: AggregateSetBucket<M>[];
}

export interface SaveSetInput {
  id?: string;
  revision?: number;
  requestId: string;
  name: string;
  mode: 'static' | 'dynamic';
  set: SetExpressionWire;
  readers?: string[];
  organizationId?: string;
}

export interface SavedObjectSet {
  id: string;
  name: string;
  mode: 'static' | 'dynamic';
  revision: number;
  readers: string[];
  set?: SetExpressionWire;
}

export interface ExecuteInterfaceActionInput {
  interface: string;
  action: string;
  object?: ObjectRef;
  objects?: ObjectRef[];
  set?: SetExpressionWire;
  maxObjects?: number;
  parameters?: Record<string, unknown>;
  requestId: string;
  scenarioId?: string;
}

export interface ExecuteInterfaceActionItem {
  target: ObjectRef;
  resolvedAction: string;
  requestId: string;
  result: ObjectRef;
}

export interface ExecuteInterfaceActionResult {
  release: string;
  interface: string;
  action: string;
  scenarioId: string | null;
  count: number;
  items: ExecuteInterfaceActionItem[];
}

export type ActionLogInput = { action?: string; release?: string; cursor?: string; limit?: number }
export interface ActionLogEntry { requestId: string; action: string; appliedAt: string; executorKind: string | null }

export interface ScenarioDerivedPropertyDiff {
  property: string;
  before: unknown;
  after: unknown;
  delta: number | null;
  percentChange: number | null;
}

export interface ScenarioObjectDerivedImpact {
  ref: ObjectRef;
  title: string | null;
  directlyEdited: boolean;
  properties: ScenarioDerivedPropertyDiff[];
}

export interface ScenarioMachineryTransition {
  ref: ObjectRef;
  processLogType: string;
  stateProperty: string;
  beforeState: string | null;
  afterState: string | null;
  terminalAfter: boolean;
}

export interface ScenarioImpactSummary {
  affectedObjectCount: number;
  rippleObjectCount: number;
  derivedPropertyChangeCount: number;
  machineryTransitionCount: number;
  truncated: boolean;
  derivedImpacts: ScenarioObjectDerivedImpact[];
  machineryTransitions: ScenarioMachineryTransition[];
}

export interface ScenarioImpactAnalysisInput {
  scenarioId: string;
  revision?: number;
  maxAffectedObjects?: number;
  includeUnchangedDerived?: boolean;
}

export interface ScenarioImpactAnalysis extends ScenarioImpactSummary {
  release: string;
  scenarioId: string;
  scenarioName: string;
  revision: number;
  evaluatedAt: string;
  changes: Changes;
}

type FunctionMetric = { name: string; function: string; path: (string|number)[] };
type BoundInput = Record<string, { value: unknown } | { input: string } | { result: string }>;
type Evidence = { object: ObjectRef; revision: number };
type Changes = { objectsCreated: number; objectsEdited: number; objectsDeleted: number; linksAdded: number; linksRemoved: number; conflicts: boolean };
export type ScenarioComparisonInput = {
  scenarios: { id: string; revision: number }[];
  aggregates?: { set: unknown; view?: string; groupBy?: string[]; metrics: Record<string, {op:'count'; property?:string}|{op:'sum'|'min'|'max'|'avg';property:string}> }[];
  metrics?: (FunctionMetric & {input:Record<string,unknown>})[];
  includeDerivedImpact?: boolean;
  maxAffectedObjects?: number;
}
type Measurements = { metrics: Record<string,Scalar>; aggregates: {count:number;items:{group:Record<string,unknown>;metrics:Record<string,number|null>}[]}[] };
export interface ScenarioComparison {
  release: string; evaluatedAt: string; baseline: Measurements;
  scenarios: (Measurements & {id:string;name:string;revision:number;changes:Changes;
    impact?: ScenarioImpactSummary;
    preview:{objects:{ref:ObjectRef;before:Record<string,unknown>|null;after:Record<string,unknown>|null;editedFields:string[];conflict:boolean}[];
      links:{type:string;from:ObjectRef;to:ObjectRef;removed:boolean;conflict:boolean}[]}})[];
}
export type ScenarioTrialInput = {
  cases: {name:string; inputs:Record<string,unknown>;evaluatedAt?:string;evidence:Evidence[]}[];
  variants: {name:string;steps:({kind:'action';name:string;action:string;input:BoundInput}|(FunctionMetric & {kind:'check';input:BoundInput;equals:Scalar}))[]}[];
  metrics:(FunctionMetric & {input:BoundInput})[];
}
type EvaluationStep = {name:string;operation:string;status:'completed'|'rejected';value?:Scalar|ObjectRef};
export interface ScenarioTrial {
  mode:'offline'; release:string;evaluatedAt:string;experimentDigest:string;
  cases:{name:string;evidence:Evidence[];evaluatedAt:string;inputDigest:string;variants:({name:string;status:'completed';steps:EvaluationStep[];metrics:Record<string,Scalar>;changes:Changes}|{name:string;status:'rejected';reason:string;steps:EvaluationStep[]})[]}[];
  summary:{name:string;completed:number;rejected:number;attemptedSteps:number}[];
}
