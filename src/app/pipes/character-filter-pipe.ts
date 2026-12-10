import { Pipe, PipeTransform } from '@angular/core';

@Pipe({
  name: 'characterFilter',
})
export class CharacterFilterPipe implements PipeTransform {
  transform(value: unknown, ...args: unknown[]): unknown {
    return null;
  }
}
