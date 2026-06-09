/**
 * Task registry. Resolves a job's `name` back to the {@link Task} that knows
 * how to process and validate it.
 */
import type { Task } from './define-task.ts'

export class TaskRegistry {
  private readonly byName = new Map<string, Task<any, any>>()

  constructor(tasks: ReadonlyArray<Task<any, any>> = []) {
    for (const t of tasks) this.add(t)
  }

  add(task: Task<any, any>): void {
    if (this.byName.has(task.name) && this.byName.get(task.name) !== task) {
      throw new Error(`Duplicate task name registered: "${task.name}"`)
    }
    this.byName.set(task.name, task)
  }

  get(name: string): Task<any, any> | undefined {
    return this.byName.get(name)
  }

  has(name: string): boolean {
    return this.byName.has(name)
  }

  names(): string[] {
    return [...this.byName.keys()]
  }
}
