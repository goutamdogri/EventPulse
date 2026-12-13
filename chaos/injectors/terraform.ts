// terraform-drift / terraform-interrupt (I13): cloud only, against a cloud environment created by make cloud-up.
//   terraform-drift      a tag changed by hand on one EC2 instance of the environment (tag:env=<env>): the next
//                        `make cloud-plan` must show it. Revert: the tag removed.
//   terraform-interrupt  `terraform apply -replace=<address>` killed (SIGKILL) after `after_s`: a stale lock and a
//                        half-replaced resource. Revert: `terraform apply` to completion (if the lock is stale it
//                        fails with its lock ID: `terraform force-unlock <ID>` by hand, the runbook's step).
import { spawn } from 'node:child_process';
import { ROOT, sh, sleep } from './kube.ts';
import { type Injector, oneOf, str } from './types.ts';

const ENVS = ['cloud-test', 'demo'] as const;
const dirOf = (env: string) => `deploy/terraform/envs/${env}`;

export const terraformDrift: Injector = {
  name: 'terraform-drift',
  summary: 'change a tag of one EC2 instance of a cloud environment by hand; revert: remove it',
  envs: ['cloud'],
  check: (p) => [...oneOf(p, 'env', ENVS), ...(str(p, 'region') ? [] : ['region is required'])],
  scope: () => ({ namespaces: [], clusterWide: true }),
  async apply(ctx, p, register) {
    const region = str(p, 'region')!;
    const id = (await sh('aws', ['ec2', 'describe-instances', '--region', region, '--filters', `Name=tag:env,Values=${p.env}`, 'Name=instance-state-name,Values=running', '--query', 'Reservations[0].Instances[0].InstanceId', '--output', 'text'])).trim();
    if (!/^i-[0-9a-f]+$/.test(id)) throw new Error(`no running instance tagged env=${p.env} in ${region}`);
    await register({ kind: 'command', cmd: 'aws', args: ['ec2', 'delete-tags', '--region', region, '--resources', id, '--tags', 'Key=chaos-drift'], why: 'remove the hand-made tag' });
    await sh('aws', ['ec2', 'create-tags', '--region', region, '--resources', id, '--tags', `Key=chaos-drift,Value=${ctx.run}`]);
    return `tag chaos-drift=${ctx.run} on ${id} (${p.env}): run make cloud-plan ENV=${p.env} to see the drift`;
  },
};

export const terraformInterrupt: Injector = {
  name: 'terraform-interrupt',
  summary: 'kill a terraform apply -replace midway; revert: apply to completion',
  envs: ['cloud'],
  check: (p) => [...oneOf(p, 'env', ENVS), ...(str(p, 'address') ? [] : ['address: the resource to -replace (cheap, e.g. a launch template) is required'])],
  scope: () => ({ namespaces: [], clusterWide: true }),
  async apply(ctx, p, register) {
    const dir = dirOf(String(p.env));
    await register({ kind: 'command', cmd: 'terraform', args: [`-chdir=${dir}`, 'apply', '-auto-approve', '-input=false'], why: 'finish the interrupted apply (force-unlock first if the lock is stale)' });
    const child = spawn('terraform', [`-chdir=${dir}`, 'apply', '-auto-approve', '-input=false', `-replace=${p.address}`], { cwd: ROOT, stdio: 'ignore' });
    await sleep(Number(p.after_s ?? 20) * 1000);
    child.kill('SIGKILL');
    ctx.log(`terraform apply killed after ${p.after_s ?? 20} s`);
    return `terraform apply -replace=${p.address} in ${dir} killed after ${p.after_s ?? 20} s`;
  },
};
