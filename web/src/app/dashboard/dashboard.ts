import { CurrencyPipe, DatePipe, DecimalPipe, TitleCasePipe } from '@angular/common';
import { HttpErrorResponse } from '@angular/common/http';
import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';

import { BrokerApi } from './broker-api';
import type { BrokerState, Job } from './broker-models';

type JobTab = 'queued' | 'running' | 'history';
const DASHBOARD_SECTIONS = [
  { id: 'overview', label: 'Overview', icon: 'grid-icon', glyph: '' },
  { id: 'queue', label: 'Job queue', icon: 'list-icon', glyph: '' },
  { id: 'nodes', label: 'Nodes', icon: 'nodes-icon', glyph: '' },
  { id: 'cost', label: 'Team costs', icon: 'cost-icon', glyph: '$' },
] as const;

@Component({
  selector: 'broker-app',
  imports: [CurrencyPipe, DatePipe, DecimalPipe, TitleCasePipe],
  templateUrl: './dashboard.html',
  styleUrl: './dashboard.css',
  changeDetection: ChangeDetectionStrategy.OnPush,
  host: { '(window:hashchange)': 'updateSection()' },
})
export class Dashboard {
  private readonly api = inject(BrokerApi);
  private submission: { payload: string; key: string } | undefined;
  protected readonly sections = DASHBOARD_SECTIONS;
  protected readonly state = signal<BrokerState | null>(null);
  protected readonly busy = signal(false);
  protected readonly error = signal('');
  protected readonly formError = signal('');
  protected readonly tab = signal<JobTab>('queued');
  protected readonly team = signal('');
  protected readonly windowSeconds = signal('0');
  protected readonly section = signal(this.sectionFromLocation());

  private readonly jobs = computed(() => this.state()?.jobs ?? []);
  protected readonly nodes = computed(() => this.state()?.nodes ?? []);
  protected readonly teams = computed(() => [...new Set(this.jobs().map(job => job.team))].sort());
  protected readonly queued = computed(() => this.jobs().filter(job => job.status === 'queued').length);
  protected readonly running = computed(() => this.jobs().filter(job => job.status === 'running').length);
  protected readonly used = computed(() => this.nodes().reduce((total, node) => total + node.used_gpus, 0));
  protected readonly capacity = computed(() => this.nodes().reduce(
    (total, node) => total + (node.status === 'ready' ? node.gpus : 0), 0,
  ));
  protected readonly costRows = computed(() => [...(this.state()?.cost.teams ?? [])].sort(
    (a, b) => b.cost_usd - a.cost_usd || a.team.localeCompare(b.team),
  ));
  protected readonly visibleJobs = computed(() => {
    const tab = this.tab();
    const team = this.team();
    return this.jobs().filter(job => {
      const isCurrent = job.status === 'queued' || job.status === 'running';
      const match = tab === 'history' ? !isCurrent : job.status === tab;
      return match && (!team || team === job.team);
    });
  });

  constructor() {
    void this.refresh();
  }

  protected async refresh() {
    await this.runAndRefresh();
  }

  protected updateSection() {
    this.section.set(this.sectionFromLocation());
  }

  protected async changeWindow(seconds: string) {
    const previous = this.windowSeconds();
    this.windowSeconds.set(seconds);
    if (!await this.runAndRefresh()) this.windowSeconds.set(previous);
  }

  protected async advance() {
    await this.runAndRefresh(() => this.api.advanceClock(300));
  }

  protected async cancel(job: Job) {
    await this.runAndRefresh(() => this.api.cancelJob(job.id));
  }

  protected openSubmission(dialog: HTMLDialogElement) {
    this.formError.set('');
    dialog.showModal();
  }

  protected async submit(event: SubmitEvent, form: HTMLFormElement, dialog: HTMLDialogElement) {
    event.preventDefault();
    if (this.busy()) return;

    const fields = new FormData(form);
    const body = {
      team: String(fields.get('team')).trim(),
      gpus: Number(fields.get('gpus')),
      estimated_minutes: Number(fields.get('estimated_minutes')),
      priority: String(fields.get('priority')) as Job['priority'],
    };
    const payload = JSON.stringify(body);
    if (this.submission?.payload !== payload) {
      this.submission = { payload, key: globalThis.crypto.randomUUID() };
    }
    const key = this.submission.key;
    this.busy.set(true);
    this.formError.set('');
    this.error.set('');
    try {
      await this.api.submitJob(body, key);
      this.submission = undefined;
      form.reset();
      this.team.set('');
      this.tab.set('queued');
      dialog.close();
      try {
        await this.load();
        location.hash = 'queue';
      } catch (error) {
        this.error.set(`Job submitted. ${this.formatError(error)}`);
      }
    } catch (error) {
      this.formError.set(this.formatError(error));
    } finally {
      this.busy.set(false);
    }
  }

  protected jobId(id: number) {
    return `J-${String(id).padStart(4, '0')}`;
  }

  protected nodeId(id: number) {
    return `N-${String(id).padStart(3, '0')}`;
  }

  protected wait(job: Job, now: number) {
    return Math.floor(((job.started_at ?? now) - job.submitted_at) / 60);
  }

  private async load() {
    this.state.set(await this.api.getState(this.windowSeconds()));
  }

  private sectionFromLocation() {
    const fragment = location.hash.slice(1);
    return this.sections.find(section => section.id === fragment)?.id ?? 'overview';
  }

  private async runAndRefresh(action?: () => Promise<unknown>) {
    if (this.busy()) return false;
    this.busy.set(true);
    this.error.set('');
    try {
      await action?.();
      await this.load();
      return true;
    } catch (error) {
      this.error.set(this.formatError(error));
      return false;
    } finally {
      this.busy.set(false);
    }
  }

  private formatError(error: unknown) {
    if (error instanceof HttpErrorResponse && typeof error.error?.error === 'string') {
      return error.error.error;
    }
    return 'Could not reach the broker. Try refreshing.';
  }
}
