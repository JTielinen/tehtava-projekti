import { Component, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { MatExpansionModule } from '@angular/material/expansion';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatSelectModule } from '@angular/material/select';
import { DisneyService } from '../services/disney';
import { CharacterFilterPipe } from '../pipes/character-filter.pipe';

@Component({
  selector: 'app-disney',
  standalone: true,
  imports: [
    CommonModule,
    FormsModule,
    MatExpansionModule,
    MatFormFieldModule,
    MatInputModule,
    MatSelectModule,
    CharacterFilterPipe
  ],
  templateUrl: './disney.html',
  styleUrl: './disney.css'
})
export class DisneyComponent implements OnInit {
  characters: any[] = [];
  searchText: string = '';
  selectedCategory: string = '';
  categories: string[] = ['Princess', 'Prince', 'Mouse', 'Duck', 'Dog', 'Cat', 'Bear'];

  constructor(private disneyService: DisneyService) { }

  ngOnInit(): void {
    this.loadCharacters();
  }

  loadCharacters(): void {
    if (this.selectedCategory === '') {
      this.disneyService.getAllCharacters().subscribe(result => {
        this.characters = Array.isArray(result.data) ? result.data : (result.data ? [result.data] : []);
      });
    } else {
      this.disneyService.getCharactersByCategory(this.selectedCategory).subscribe(result => {
        this.characters = Array.isArray(result.data) ? result.data : (result.data ? [result.data] : []);
      });
    }
  }

  onCategoryChange(): void {
    this.loadCharacters();
  }
}
