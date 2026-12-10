import { Pipe, PipeTransform } from '@angular/core';

@Pipe({
  name: 'characterFilter',
  standalone: true
})
export class CharacterFilterPipe implements PipeTransform {

  transform(characters: any[], searchText: string): any[] {
    if (!characters) {
      return [];
    }
    if (!searchText || searchText.trim() === '') {
      return characters;
    }

    const search = searchText.toLowerCase();
    return characters.filter(character =>
      character.name && character.name.toLowerCase().includes(search)
    );
  }

}
