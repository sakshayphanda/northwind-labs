type JobStatus = 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelled';

export interface Job {
  id: number;
  team: string;
  gpus: number;
  estimated_minutes: number;
  priority: 'low' | 'normal' | 'high';
  status: JobStatus;
  submitted_at: number;
  started_at: number | null;
  node_id: number | null;
}

interface Node {
  id: number;
  team: string;
  type: string;
  gpus: number;
  used_gpus: number;
  status: 'booting' | 'ready';
}

interface TeamCost {
  team: string;
  cost_usd: number;
  gpu_hours: number;
}

export interface BrokerState {
  now: number;
  origin: number;
  node_limit: number;
  idle_minutes: number;
  jobs: Job[];
  nodes: Node[];
  cost: {
    start: number;
    end: number;
    cost_usd: number;
    gpu_hours: number;
    teams: TeamCost[];
  };
}

export type JobSubmission = Pick<Job, 'team' | 'gpus' | 'estimated_minutes' | 'priority'>;
